package nats

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/astraive/loza/collector/internal/eventbus"
	"github.com/nats-io/nats.go/jetstream"
)

type subscribeTestJetStream struct {
	jetstream.JetStream
	consumer jetstream.Consumer
}

func (j subscribeTestJetStream) CreateOrUpdateConsumer(context.Context, string, jetstream.ConsumerConfig) (jetstream.Consumer, error) {
	return j.consumer, nil
}

type subscribeTestConsumer struct {
	jetstream.Consumer
	iter stoppableIterator
}

func (c subscribeTestConsumer) Messages(...jetstream.PullMessagesOpt) (jetstream.MessagesContext, error) {
	return c.iter.(jetstream.MessagesContext), nil
}

type subscribeTestIterator struct {
	jetstream.MessagesContext
	message   jetstream.Msg
	delivered chan struct{}
	stopped   chan struct{}
	once      sync.Once
}

func (i *subscribeTestIterator) Next(...jetstream.NextOpt) (jetstream.Msg, error) {
	var msg jetstream.Msg
	i.once.Do(func() {
		msg = i.message
		close(i.delivered)
	})
	if msg != nil {
		return msg, nil
	}
	return nil, jetstream.ErrMsgIteratorClosed
}

func (i *subscribeTestIterator) Stop() {
	select {
	case <-i.stopped:
	default:
		close(i.stopped)
	}
}

type subscribeTestMessage struct{ jetstream.Msg }

func (subscribeTestMessage) Data() []byte { return []byte(`{"id":"test"}`) }
func (subscribeTestMessage) Ack() error   { return nil }
func (subscribeTestMessage) Nak() error   { return nil }

// TestSubscribeCallerCancelCancelsHandlerContext exercises Subscribe's actual
// consumer wiring and verifies caller cancellation reaches the handler.
func TestSubscribeCallerCancelCancelsHandlerContext(t *testing.T) {
	callerCtx, callerCancel := context.WithCancel(context.Background())
	defer callerCancel()
	iter := &subscribeTestIterator{
		message:   subscribeTestMessage{},
		delivered: make(chan struct{}),
		stopped:   make(chan struct{}),
	}
	busCtx, busCancel := context.WithCancel(context.Background())
	bus := &natsBus{
		ctx:    busCtx,
		cancel: busCancel,
		js: subscribeTestJetStream{
			consumer: subscribeTestConsumer{iter: iter},
		},
	}
	defer bus.Close(context.Background())
	handlerCtx := make(chan context.Context, 1)
	if err := bus.Subscribe(callerCtx, "test.subject", "", func(ctx context.Context, _ eventbus.Message) error {
		handlerCtx <- ctx
		return nil
	}); err != nil {
		t.Fatalf("Subscribe: %v", err)
	}
	select {
	case <-iter.delivered:
	case <-time.After(time.Second):
		t.Fatal("Subscribe did not dispatch the fake message")
	}
	var got context.Context
	select {
	case got = <-handlerCtx:
	case <-time.After(time.Second):
		t.Fatal("handler was not called")
	}
	bus.mu.Lock()
	if len(bus.subs) != 1 {
		bus.mu.Unlock()
		t.Fatalf("active subscriptions = %d, want 1", len(bus.subs))
	}
	done := bus.subs[0].done
	bus.mu.Unlock()
	callerCancel()
	select {
	case <-got.Done():
	case <-time.After(time.Second):
		t.Fatal("caller cancellation did not cancel handler context")
	}
	select {
	case <-iter.stopped:
	case <-time.After(time.Second):
		t.Fatal("caller cancellation did not stop the JetStream iterator")
	}
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("subscription did not exit after caller cancellation")
	}
	bus.mu.Lock()
	remaining := len(bus.subs)
	bus.mu.Unlock()
	if remaining != 0 {
		t.Fatalf("cancelled subscription remains registered: %d", remaining)
	}
	if err := bus.Close(context.Background()); err != nil {
		t.Fatalf("Close: %v", err)
	}
}

// Tests require a running NATS server. Use build tag for CI.
// go test -tags=integration ./internal/eventbus/nats/...

var errIteratorBoom = errors.New("iterator error")

// errorIterator mimics a persistently failing iter.Next() (e.g. a deleted
// consumer): it returns an error immediately on every call.
type errorIterator struct {
	calls atomic.Int32
}

func (i *errorIterator) Next(_ ...jetstream.NextOpt) (jetstream.Msg, error) {
	i.calls.Add(1)
	return nil, errIteratorBoom
}

func noopHandler(context.Context, eventbus.Message) error { return nil }

// TestConsumeMessagesBacksOffOnIteratorError verifies that repeated iterator
// errors trigger a capped exponential backoff instead of a tight retry loop.
func TestConsumeMessagesBacksOffOnIteratorError(t *testing.T) {
	closed := &atomic.Bool{}
	iter := &errorIterator{}
	ctx := context.Background()

	var backoffs []time.Duration
	stopAfter := 5
	sleep := func(_ context.Context, d time.Duration) bool {
		backoffs = append(backoffs, d)
		return len(backoffs) < stopAfter
	}

	const initial, max = 10 * time.Millisecond, 40 * time.Millisecond
	consumeMessages(ctx, closed, iter, "subject", noopHandler, sleep, initial, max)

	if got := int(iter.calls.Load()); got != stopAfter {
		t.Fatalf("iter.Next calls = %d, want %d", got, stopAfter)
	}
	want := []time.Duration{10, 20, 40, 40, 40}
	for i, d := range want {
		want[i] = d * time.Millisecond
	}
	if len(backoffs) != len(want) {
		t.Fatalf("backoffs = %v, want %v", backoffs, want)
	}
	for i := range want {
		if backoffs[i] != want[i] {
			t.Fatalf("backoff[%d] = %v, want %v (full: %v)", i, backoffs[i], want[i], backoffs)
		}
	}
}

// TestConsumeMessagesDoesNotHotLoop uses real sleeps to show that a persistent
// iterator error does not spin the CPU: the number of Next calls stays bounded
// by the backoff interval.
func TestConsumeMessagesDoesNotHotLoop(t *testing.T) {
	closed := &atomic.Bool{}
	iter := &errorIterator{}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	const window = 120 * time.Millisecond
	const backoff = 20 * time.Millisecond
	time.AfterFunc(window, cancel)
	consumeMessages(ctx, closed, iter, "subject", noopHandler, sleepWithContext, backoff, backoff)

	calls := int(iter.calls.Load())
	// Without backoff this would be thousands of calls in the same window.
	if calls > 20 {
		t.Fatalf("iter.Next called %d times in %v — hot loop not throttled", calls, window)
	}
	if calls < 2 {
		t.Fatalf("iter.Next called only %d time(s) — expected retries with backoff", calls)
	}
}

// TestConsumeMessagesStopsWhenClosed verifies the loop exits after a backoff
// if the bus is closed while it is waiting.
func TestConsumeMessagesStopsWhenClosed(t *testing.T) {
	closed := &atomic.Bool{}
	iter := &errorIterator{}
	ctx := context.Background()

	sleep := func(context.Context, time.Duration) bool {
		closed.Store(true)
		return true
	}
	consumeMessages(ctx, closed, iter, "subject", noopHandler, sleep, time.Millisecond, time.Millisecond)

	if got := int(iter.calls.Load()); got != 1 {
		t.Fatalf("iter.Next calls = %d, want 1 (must stop once closed)", got)
	}
}

func TestNATSRequiresConnection(t *testing.T) {
	_, err := New(context.Background(), eventbus.Config{
		Type: "nats",
		NATS: eventbus.NATSConfig{
			URL: "nats://127.0.0.1:4222",
		},
	})
	// Should fail if no NATS running — that's expected in unit tests
	if err != nil {
		t.Skipf("NATS not available: %v", err)
	}
}

func TestNATSBusContract(t *testing.T) {
	bus, err := New(context.Background(), eventbus.Config{
		Type:     "nats",
		Topic:    "loza.test.events",
		DLQTopic: "loza.test.dlq",
		NATS: eventbus.NATSConfig{
			URL:     "nats://127.0.0.1:4222",
			Stream:  "LOZA_TEST",
			Subject: "loza.test.events",
			Durable: "loza-test-worker",
		},
	})
	if err != nil {
		t.Skipf("NATS not available: %v", err)
	}
	defer bus.Close(context.Background())

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	done := make(chan struct{})
	handler := func(_ context.Context, msg eventbus.Message) error {
		close(done)
		return msg.Ack(ctx)
	}

	if err := bus.Subscribe(ctx, "loza.test.events", "loza-test-worker", handler); err != nil {
		t.Fatalf("subscribe: %v", err)
	}

	envelopes := []eventbus.Envelope{
		{ID: "nats-1", Event: "test.event", Timestamp: time.Now(), Body: []byte(`{"x":1}`)},
	}
	if err := bus.Publish(ctx, "loza.test.events", envelopes); err != nil {
		t.Fatalf("publish: %v", err)
	}

	select {
	case <-done:
		// success
	case <-ctx.Done():
		t.Fatal("timeout waiting for message")
	}
}

// blockingIterator models jetstream.MessagesContext.Next with NextContext:
// Next blocks until the context is cancelled (returning ctx.Err) or Stop is
// called (returning ErrMsgIteratorClosed). It also records whether callers
// passed a NextOpt, since an option-less Next cannot be cancelled at all.
type blockingIterator struct {
	ctx     context.Context
	entered chan struct{}
	stopped chan struct{}
	once    sync.Once

	mu       sync.Mutex
	nextOpts int
}

func newBlockingIterator(ctx context.Context) *blockingIterator {
	return &blockingIterator{
		ctx:     ctx,
		entered: make(chan struct{}),
		stopped: make(chan struct{}),
	}
}

func (i *blockingIterator) Next(opts ...jetstream.NextOpt) (jetstream.Msg, error) {
	i.once.Do(func() { close(i.entered) })
	i.mu.Lock()
	if len(opts) > 0 {
		i.nextOpts++
	}
	i.mu.Unlock()

	select {
	case <-i.ctx.Done():
		return nil, i.ctx.Err()
	case <-i.stopped:
		return nil, jetstream.ErrMsgIteratorClosed
	}
}

func (i *blockingIterator) Stop() {
	select {
	case <-i.stopped:
	default:
		close(i.stopped)
	}
}

func (i *blockingIterator) calledWithContextOption() bool {
	i.mu.Lock()
	defer i.mu.Unlock()
	return i.nextOpts > 0
}

// TestConsumeStopsOnContextCancel reproduces MASS-0181: a blocked iter.Next
// must not keep the consumer goroutine alive after the Subscribe context is
// cancelled.
func TestConsumeStopsOnContextCancel(t *testing.T) {
	subCtx, cancel := context.WithCancel(context.Background())
	defer cancel()

	iter := newBlockingIterator(subCtx)
	bus := &natsBus{}
	handler := func(context.Context, eventbus.Message) error { return nil }

	done := make(chan struct{})
	go func() {
		bus.consume(subCtx, iter, "loza.test.events", handler)
		close(done)
	}()

	// Wait until the consumer is blocked inside Next.
	select {
	case <-iter.entered:
	case <-time.After(2 * time.Second):
		t.Fatal("consumer never called Next")
	}

	cancel()

	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("consumer goroutine did not exit after context cancellation")
	}

	if !iter.calledWithContextOption() {
		t.Fatal("Next was called without a context option; a blocked iterator would not be cancelled")
	}
}

// TestCloseCancelsAndStopsSubscriptions verifies that the cancel hooks stored
// in b.subs are actually wired up by Close.
func TestCloseCancelsAndStopsSubscriptions(t *testing.T) {
	cancelCalled := make(chan struct{})
	stopCalled := make(chan struct{})

	bus := &natsBus{
		cancel: func() {},
		subs: []subscription{
			{
				cancel: func() { close(cancelCalled) },
				stop:   func() { close(stopCalled) },
			},
		},
	}

	if err := bus.Close(context.Background()); err != nil {
		t.Fatalf("Close: %v", err)
	}

	select {
	case <-cancelCalled:
	case <-time.After(time.Second):
		t.Fatal("subscription cancel hook was not called by Close")
	}
	select {
	case <-stopCalled:
	case <-time.After(time.Second):
		t.Fatal("subscription stop hook was not called by Close")
	}
	if len(bus.subs) != 0 {
		t.Fatalf("expected subscriptions to be cleared on Close, got %d", len(bus.subs))
	}
}

// TestSubscribeCloseCancelsHandlerContext verifies bus shutdown reaches the
// handler context created by the production Subscribe path.
func TestSubscribeCloseCancelsHandlerContext(t *testing.T) {
	busCtx, busCancel := context.WithCancel(context.Background())
	iter := &subscribeTestIterator{
		message:   subscribeTestMessage{},
		delivered: make(chan struct{}),
		stopped:   make(chan struct{}),
	}
	bus := &natsBus{
		ctx:    busCtx,
		cancel: busCancel,
		js: subscribeTestJetStream{
			consumer: subscribeTestConsumer{iter: iter},
		},
	}
	defer bus.Close(context.Background())
	handlerCtx := make(chan context.Context, 1)
	if err := bus.Subscribe(context.Background(), "test.subject", "", func(ctx context.Context, _ eventbus.Message) error {
		handlerCtx <- ctx
		return nil
	}); err != nil {
		t.Fatalf("Subscribe: %v", err)
	}
	select {
	case <-iter.delivered:
	case <-time.After(time.Second):
		t.Fatal("Subscribe did not dispatch the fake message")
	}
	var got context.Context
	select {
	case got = <-handlerCtx:
	case <-time.After(time.Second):
		t.Fatal("handler was not called")
	}
	if err := bus.Close(context.Background()); err != nil {
		t.Fatalf("Close: %v", err)
	}
	select {
	case <-got.Done():
	case <-time.After(time.Second):
		t.Fatal("bus Close did not cancel handler context")
	}
	if !errors.Is(busCtx.Err(), context.Canceled) {
		t.Fatalf("bus context not cancelled by Close: %v", busCtx.Err())
	}
	select {
	case <-iter.stopped:
	case <-time.After(time.Second):
		t.Fatal("Close did not stop the iterator")
	}
}

// A zero-value natsBus with its closed flag set short-circuits inside Publish,
// so PublishDLQ's header logic can be exercised without a running NATS server.
func TestPublishDLQNilReason(t *testing.T) {
	bus := &natsBus{}
	bus.closed.Store(true)

	env := eventbus.Envelope{ID: "dlq-nil-reason", Headers: map[string]string{}}

	defer func() {
		if r := recover(); r != nil {
			t.Fatalf("PublishDLQ panicked with a nil reason: %v", r)
		}
	}()

	err := bus.PublishDLQ(context.Background(), env, nil)
	if !errors.Is(err, eventbus.ErrBusClosed) {
		t.Fatalf("PublishDLQ() error = %v, want %v", err, eventbus.ErrBusClosed)
	}
	// A nil reason is now recorded with the default DLQ reason instead of
	// being omitted (or dereferenced).
	if got := env.Headers["dlq_reason"]; got != eventbus.DLQReasonUnknown {
		t.Fatalf("PublishDLQ() dlq_reason = %q for a nil reason, want %q", got, eventbus.DLQReasonUnknown)
	}
	if env.Headers["dlq_time"] == "" {
		t.Fatal("PublishDLQ() did not set dlq_time")
	}
}

func TestPublishDLQNonNilReason(t *testing.T) {
	bus := &natsBus{}
	bus.closed.Store(true)

	env := eventbus.Envelope{ID: "dlq-reason", Headers: map[string]string{}}

	err := bus.PublishDLQ(context.Background(), env, errors.New("boom"))
	if !errors.Is(err, eventbus.ErrBusClosed) {
		t.Fatalf("PublishDLQ() error = %v, want %v", err, eventbus.ErrBusClosed)
	}
	if got := env.Headers["dlq_reason"]; got != "boom" {
		t.Fatalf("dlq_reason = %q, want %q", got, "boom")
	}
	if env.Headers["dlq_time"] == "" {
		t.Fatal("PublishDLQ() did not set dlq_time")
	}
}

type contextTestJetStream struct {
	jetstream.JetStream
	consumer jetstream.Consumer
}

func (j contextTestJetStream) CreateOrUpdateConsumer(context.Context, string, jetstream.ConsumerConfig) (jetstream.Consumer, error) {
	return j.consumer, nil
}

type contextTestConsumer struct {
	jetstream.Consumer
	iter jetstream.MessagesContext
}

func (c contextTestConsumer) Messages(...jetstream.PullMessagesOpt) (jetstream.MessagesContext, error) {
	return c.iter, nil
}

type contextTestIterator struct {
	jetstream.MessagesContext
	first     jetstream.Msg
	stopped   chan struct{}
	stopCalls atomic.Int32
	stopOnce  sync.Once
}

func (i *contextTestIterator) Next(...jetstream.NextOpt) (jetstream.Msg, error) {
	if i.first != nil {
		msg := i.first
		i.first = nil
		return msg, nil
	}
	<-i.stopped
	return nil, jetstream.ErrMsgIteratorClosed
}

func (i *contextTestIterator) Stop() {
	i.stopCalls.Add(1)
	i.stopOnce.Do(func() { close(i.stopped) })
}

func TestSubscribeCallerContextCancelsHandler(t *testing.T) {
	busCtx, busCancel := context.WithCancel(context.Background())
	iter := &contextTestIterator{first: ackTestMsg(t, "context-event"), stopped: make(chan struct{})}
	b := &natsBus{ctx: busCtx, cancel: busCancel, js: contextTestJetStream{consumer: contextTestConsumer{iter: iter}}}
	defer b.Close(context.Background())

	callerCtx, callerCancel := context.WithCancel(context.Background())
	defer callerCancel()
	handled := make(chan context.Context, 1)
	if err := b.Subscribe(callerCtx, "events", "worker", func(ctx context.Context, msg eventbus.Message) error {
		handled <- ctx
		return msg.Ack(ctx)
	}); err != nil {
		t.Fatal(err)
	}
	b.mu.Lock()
	done := b.subs[0].done
	b.mu.Unlock()

	var handlerCtx context.Context
	select {
	case handlerCtx = <-handled:
	case <-time.After(time.Second):
		t.Fatal("handler was not called")
	}
	callerCancel()
	select {
	case <-handlerCtx.Done():
	case <-time.After(time.Second):
		t.Fatalf("caller cancellation did not reach handler context: %v", handlerCtx.Err())
	}
	select {
	case <-iter.stopped:
	case <-time.After(time.Second):
		t.Fatal("caller cancellation did not stop the iterator")
	}
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("subscription did not finish after caller cancellation")
	}
	if got := iter.stopCalls.Load(); got != 1 {
		t.Fatalf("iterator Stop called %d times, want exactly once", got)
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	if len(b.subs) != 0 {
		t.Fatalf("caller cancellation left %d subscriptions registered", len(b.subs))
	}
}

type fakePubAckFuture struct {
	jetstream.PubAckFuture
	okCh  chan *jetstream.PubAck
	errCh chan error
}

func newFakePubAckFuture() *fakePubAckFuture {
	return &fakePubAckFuture{
		okCh:  make(chan *jetstream.PubAck, 1),
		errCh: make(chan error, 1),
	}
}

func (f *fakePubAckFuture) Ok() <-chan *jetstream.PubAck { return f.okCh }
func (f *fakePubAckFuture) Err() <-chan error            { return f.errCh }

type asyncPublishJetStream struct {
	jetstream.JetStream
	mu          sync.Mutex
	subjects    []string
	payloads    [][]byte
	futures     []*fakePubAckFuture
	onSubmit    func(count int, futures []*fakePubAckFuture)
	submitErrAt int
	submitErr   error
}

func (j *asyncPublishJetStream) PublishAsync(subject string, payload []byte, _ ...jetstream.PublishOpt) (jetstream.PubAckFuture, error) {
	j.mu.Lock()
	idx := len(j.futures)
	if j.submitErr != nil && idx == j.submitErrAt {
		j.mu.Unlock()
		return nil, j.submitErr
	}
	f := newFakePubAckFuture()
	j.subjects = append(j.subjects, subject)
	j.payloads = append(j.payloads, append([]byte(nil), payload...))
	j.futures = append(j.futures, f)
	count := len(j.futures)
	futuresCopy := append([]*fakePubAckFuture(nil), j.futures...)
	cb := j.onSubmit
	j.mu.Unlock()

	if cb != nil {
		cb(count, futuresCopy)
	}
	return f, nil
}

func TestNATSPublishPipelinesWithPublishAsync(t *testing.T) {
	const batchSize = 5
	js := &asyncPublishJetStream{
		onSubmit: func(count int, futures []*fakePubAckFuture) {
			// Only resolve all futures once the entire batch has been submitted.
			// If Publish awaited each future synchronously, this would deadlock.
			if count == batchSize {
				for _, f := range futures {
					f.okCh <- &jetstream.PubAck{}
				}
			}
		},
	}
	bus := &natsBus{
		js:  js,
		cfg: eventbus.NATSConfig{Subject: "loza.events.raw"},
	}

	events := make([]eventbus.Envelope, batchSize)
	for i := range events {
		events[i] = eventbus.Envelope{ID: "evt", Body: []byte(`{"ok":true}`)}
	}

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	if err := bus.Publish(ctx, "loza.test.batch", events); err != nil {
		t.Fatalf("Publish: %v", err)
	}

	js.mu.Lock()
	defer js.mu.Unlock()
	if len(js.futures) != batchSize {
		t.Fatalf("PublishAsync calls = %d, want %d", len(js.futures), batchSize)
	}
	for i, subj := range js.subjects {
		if subj != "loza.test.batch" {
			t.Fatalf("subject[%d] = %q, want loza.test.batch", i, subj)
		}
	}
}

func TestNATSPublishReturnsErrorWhenAnyPubAckFutureFails(t *testing.T) {
	const batchSize = 4
	wantErr := errors.New("stream storage full")
	js := &asyncPublishJetStream{
		onSubmit: func(count int, futures []*fakePubAckFuture) {
			if count == batchSize {
				futures[0].okCh <- &jetstream.PubAck{}
				futures[1].errCh <- wantErr
				futures[2].okCh <- &jetstream.PubAck{}
				futures[3].okCh <- &jetstream.PubAck{}
			}
		},
	}
	bus := &natsBus{
		js:  js,
		cfg: eventbus.NATSConfig{Subject: "loza.events.raw"},
	}

	events := make([]eventbus.Envelope, batchSize)
	for i := range events {
		events[i] = eventbus.Envelope{ID: "evt", Body: []byte(`{"ok":true}`)}
	}

	err := bus.Publish(context.Background(), "", events)
	if !errors.Is(err, wantErr) {
		t.Fatalf("Publish error = %v, want %v", err, wantErr)
	}
}

func TestNATSPullMaxMessagesConfig(t *testing.T) {
	defaultBus := &natsBus{}
	if got := defaultBus.pullMaxMessages(); got != defaultNATSPullMaxMessages {
		t.Fatalf("default pullMaxMessages = %d, want %d", got, defaultNATSPullMaxMessages)
	}

	configuredBus := &natsBus{cfg: eventbus.NATSConfig{PullMaxMessages: 250}}
	if got := configuredBus.pullMaxMessages(); got != 250 {
		t.Fatalf("configured pullMaxMessages = %d, want 250", got)
	}
}

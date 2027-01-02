package nats

import (
	"context"
	"encoding/json"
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

type capturingPublishJetStream struct {
	jetstream.JetStream
	mu       sync.Mutex
	subjects []string
	payloads [][]byte
}

func (j *capturingPublishJetStream) Publish(_ context.Context, subject string, payload []byte, _ ...jetstream.PublishOpt) (*jetstream.PubAck, error) {
	j.mu.Lock()
	defer j.mu.Unlock()
	j.subjects = append(j.subjects, subject)
	cp := make([]byte, len(payload))
	copy(cp, payload)
	j.payloads = append(j.payloads, cp)
	return &jetstream.PubAck{}, nil
}

func TestPublishDLQNilReason(t *testing.T) {
	js := &capturingPublishJetStream{}
	bus := &natsBus{js: js}

	callerHeaders := map[string]string{"trace": "t-1"}
	env := eventbus.Envelope{ID: "dlq-nil-reason", Headers: callerHeaders}

	defer func() {
		if r := recover(); r != nil {
			t.Fatalf("PublishDLQ panicked with a nil reason: %v", r)
		}
	}()

	if err := bus.PublishDLQ(context.Background(), env, nil); err != nil {
		t.Fatalf("PublishDLQ() error = %v, want nil", err)
	}
	if len(js.payloads) != 1 {
		t.Fatalf("published payloads = %d, want 1", len(js.payloads))
	}
	var published eventbus.Envelope
	if err := json.Unmarshal(js.payloads[0], &published); err != nil {
		t.Fatalf("unmarshal published envelope: %v", err)
	}
	if got := published.Headers["dlq_reason"]; got != eventbus.DLQReasonUnknown {
		t.Fatalf("PublishDLQ() dlq_reason = %q for a nil reason, want %q", got, eventbus.DLQReasonUnknown)
	}
	if published.Headers["dlq_time"] == "" {
		t.Fatal("PublishDLQ() did not set dlq_time")
	}
	if got := published.Headers["trace"]; got != "t-1" {
		t.Fatalf("PublishDLQ() lost original header trace = %q, want %q", got, "t-1")
	}
	if _, ok := callerHeaders["dlq_reason"]; ok {
		t.Fatal("PublishDLQ mutated caller Headers with dlq_reason")
	}
	if _, ok := callerHeaders["dlq_time"]; ok {
		t.Fatal("PublishDLQ mutated caller Headers with dlq_time")
	}
}

func TestPublishDLQNonNilReason(t *testing.T) {
	js := &capturingPublishJetStream{}
	bus := &natsBus{js: js}

	callerHeaders := map[string]string{"source": "ingest"}
	env := eventbus.Envelope{ID: "dlq-reason", Headers: callerHeaders}

	if err := bus.PublishDLQ(context.Background(), env, errors.New("boom")); err != nil {
		t.Fatalf("PublishDLQ() error = %v, want nil", err)
	}
	if len(js.payloads) != 1 {
		t.Fatalf("published payloads = %d, want 1", len(js.payloads))
	}
	var published eventbus.Envelope
	if err := json.Unmarshal(js.payloads[0], &published); err != nil {
		t.Fatalf("unmarshal published envelope: %v", err)
	}
	if got := published.Headers["dlq_reason"]; got != "boom" {
		t.Fatalf("dlq_reason = %q, want %q", got, "boom")
	}
	if published.Headers["dlq_time"] == "" {
		t.Fatal("PublishDLQ() did not set dlq_time")
	}
	if got := published.Headers["source"]; got != "ingest" {
		t.Fatalf("PublishDLQ() lost original header source = %q, want %q", got, "ingest")
	}
	if _, ok := callerHeaders["dlq_reason"]; ok {
		t.Fatal("PublishDLQ mutated caller Headers with dlq_reason")
	}
	if _, ok := callerHeaders["dlq_time"]; ok {
		t.Fatal("PublishDLQ mutated caller Headers with dlq_time")
	}
}

func TestPublishDLQClosedBusDoesNotMutateHeaders(t *testing.T) {
	bus := &natsBus{}
	bus.closed.Store(true)

	callerHeaders := map[string]string{"k": "v"}
	env := eventbus.Envelope{ID: "dlq-closed", Headers: callerHeaders}

	err := bus.PublishDLQ(context.Background(), env, errors.New("boom"))
	if !errors.Is(err, eventbus.ErrBusClosed) {
		t.Fatalf("PublishDLQ() error = %v, want %v", err, eventbus.ErrBusClosed)
	}
	if _, ok := callerHeaders["dlq_reason"]; ok {
		t.Fatal("PublishDLQ mutated caller Headers on closed bus")
	}
	if _, ok := callerHeaders["dlq_time"]; ok {
		t.Fatal("PublishDLQ mutated caller Headers on closed bus")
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

type orderCheckMsg struct {
	jetstream.Msg
	data       []byte
	connClosed *atomic.Bool
	ackCalled  atomic.Bool
	ackAfter   atomic.Bool
}

func (m *orderCheckMsg) Data() []byte { return m.data }
func (m *orderCheckMsg) Ack() error {
	if m.connClosed.Load() {
		m.ackAfter.Store(true)
	}
	m.ackCalled.Store(true)
	return nil
}
func (m *orderCheckMsg) Nak() error { return nil }

func TestCloseWaitsForInFlightHandlerAckBeforeClosingConn(t *testing.T) {
	busCtx, busCancel := context.WithCancel(context.Background())
	var connClosed atomic.Bool
	msg := &orderCheckMsg{
		data:       []byte(`{"id":"inflight-1"}`),
		connClosed: &connClosed,
	}
	iter := &contextTestIterator{
		first:   msg,
		stopped: make(chan struct{}),
	}
	b := &natsBus{
		ctx:    busCtx,
		cancel: busCancel,
		js:     contextTestJetStream{consumer: contextTestConsumer{iter: iter}},
		closeConnFn: func() {
			connClosed.Store(true)
		},
	}

	handlerStarted := make(chan struct{})
	releaseHandler := make(chan struct{})
	if err := b.Subscribe(context.Background(), "events", "worker", func(ctx context.Context, m eventbus.Message) error {
		close(handlerStarted)
		<-releaseHandler
		return m.Ack(ctx)
	}); err != nil {
		t.Fatalf("Subscribe: %v", err)
	}

	select {
	case <-handlerStarted:
	case <-time.After(2 * time.Second):
		t.Fatal("handler did not start")
	}

	closeDone := make(chan error, 1)
	go func() {
		closeCtx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		closeDone <- b.Close(closeCtx)
	}()

	select {
	case err := <-closeDone:
		t.Fatalf("Close returned before in-flight handler finished: %v", err)
	case <-time.After(40 * time.Millisecond):
	}
	if connClosed.Load() {
		t.Fatal("connection was closed while handler was still in flight")
	}

	close(releaseHandler)

	select {
	case err := <-closeDone:
		if err != nil {
			t.Fatalf("Close returned error: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("Close did not return after handler finished")
	}

	if !msg.ackCalled.Load() {
		t.Fatal("handler Ack was not called")
	}
	if msg.ackAfter.Load() {
		t.Fatal("handler Ack ran after connection was closed")
	}
	if !connClosed.Load() {
		t.Fatal("expected connection to be closed after Close finished")
	}
}

func TestCloseReturnsCtxErrOnTimeout(t *testing.T) {
	busCtx, busCancel := context.WithCancel(context.Background())
	var connClosed atomic.Bool
	iter := &contextTestIterator{
		first:   ackTestMsg(t, "stuck-1"),
		stopped: make(chan struct{}),
	}
	b := &natsBus{
		ctx:    busCtx,
		cancel: busCancel,
		js:     contextTestJetStream{consumer: contextTestConsumer{iter: iter}},
		closeConnFn: func() {
			connClosed.Store(true)
		},
	}

	handlerStarted := make(chan struct{})
	releaseHandler := make(chan struct{})
	defer close(releaseHandler)

	if err := b.Subscribe(context.Background(), "events", "worker", func(_ context.Context, _ eventbus.Message) error {
		close(handlerStarted)
		<-releaseHandler
		return nil
	}); err != nil {
		t.Fatalf("Subscribe: %v", err)
	}

	select {
	case <-handlerStarted:
	case <-time.After(2 * time.Second):
		t.Fatal("handler did not start")
	}

	closeCtx, cancel := context.WithTimeout(context.Background(), 30*time.Millisecond)
	defer cancel()
	err := b.Close(closeCtx)
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("Close() error = %v, want %v", err, context.DeadlineExceeded)
	}
	if !connClosed.Load() {
		t.Fatal("expected connection to be closed even when Close times out")
	}
}

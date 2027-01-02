package redis

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/astraive/loza/collector/internal/eventbus"
	goredis "github.com/redis/go-redis/v9"
)

// redisErrorStub mimics a go-redis server reply so we can exercise wrapped
// errors without a live Redis instance.
type redisErrorStub string

func (e redisErrorStub) Error() string { return string(e) }
func (e redisErrorStub) RedisError()   {}

// TestIsBusyGroupErr is the regression test for the BUSYGROUP detection used
// by both New and Subscribe. The wrapped-reply cases fail with the old exact
// string comparison that New used (and that isBusyGroupErr inherited).
func TestIsBusyGroupErr(t *testing.T) {
	const exact = "BUSYGROUP Consumer Group name already exists"

	tests := []struct {
		name string
		err  error
		want bool
	}{
		{"nil", nil, false},
		{"exact message", errors.New(exact), true},
		{"prefix variant", errors.New(exact + " (driver variant)"), true},
		{"wrapped redis reply", fmt.Errorf("create group: %w", redisErrorStub(exact)), true},
		{"ERR prefixed reply", redisErrorStub("ERR " + exact), true},
		{"unrelated error", errors.New("WRONGTYPE Operation against a key"), false},
		{"other BUSY code", redisErrorStub("BUSYKEY Target key name already exists"), false},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := isBusyGroupErr(tt.err); got != tt.want {
				t.Fatalf("isBusyGroupErr(%v) = %v, want %v", tt.err, got, tt.want)
			}
		})
	}
}

// TestNewPreexistingGroup verifies the real New code path: starting with a
// group that already exists must not fail. This exercises the New call site
// that previously used a brittle exact-string comparison.
func TestNewPreexistingGroup(t *testing.T) {
	m := miniredis.RunT(t)
	defer m.Close()

	ctx := context.Background()
	const stream = "loza.test.events"
	const group = "loza-test-group"

	setup := goredis.NewClient(&goredis.Options{Addr: m.Addr()})
	defer setup.Close()
	if err := setup.XGroupCreateMkStream(ctx, stream, group, "0").Err(); err != nil {
		t.Fatalf("pre-create group: %v", err)
	}

	bus, err := New(ctx, eventbus.Config{
		Type:          "redis",
		Topic:         stream,
		ConsumerGroup: group,
		Redis: eventbus.RedisConfig{
			Addr:   m.Addr(),
			Stream: stream,
			Group:  group,
		},
	})
	if err != nil {
		t.Fatalf("New with pre-existing group: %v", err)
	}
	defer bus.Close(ctx)
}

func TestRedisRequiresConnection(t *testing.T) {
	_, err := New(context.Background(), eventbus.Config{
		Type: "redis",
		Redis: eventbus.RedisConfig{
			Addr: "127.0.0.1:6379",
		},
	})
	if err != nil {
		t.Skipf("Redis not available: %v", err)
	}
}

func TestRedisBusContract(t *testing.T) {
	bus, err := New(context.Background(), eventbus.Config{
		Type:          "redis",
		Topic:         "loza.test.events",
		ConsumerGroup: "loza-test-group",
		Redis: eventbus.RedisConfig{
			Addr:   "127.0.0.1:6379",
			Stream: "loza.test.events",
			Group:  "loza-test-group",
		},
	})
	if err != nil {
		t.Skipf("Redis not available: %v", err)
	}
	defer bus.Close(context.Background())

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	done := make(chan struct{})
	handler := func(_ context.Context, msg eventbus.Message) error {
		close(done)
		return msg.Ack(ctx)
	}

	if err := bus.Subscribe(ctx, "loza.test.events", "loza-test-group", handler); err != nil {
		t.Fatalf("subscribe: %v", err)
	}

	envelopes := []eventbus.Envelope{
		{ID: "redis-1", Event: "test.event", Timestamp: time.Now(), Body: []byte(`{"x":1}`)},
	}
	if err := bus.Publish(ctx, "loza.test.events", envelopes); err != nil {
		t.Fatalf("publish: %v", err)
	}

	select {
	case <-done:
	case <-ctx.Done():
		t.Fatal("timeout waiting for message")
	}
}

// newTestBus creates a Redis bus backed by an in-process miniredis server.
func newTestBus(t *testing.T, stream, group, dlq string) (*redisBus, context.CancelFunc) {
	t.Helper()
	mr := miniredis.RunT(t)
	ctx, cancel := context.WithCancel(context.Background())
	bus, err := New(ctx, eventbus.Config{
		Type:          "redis",
		Topic:         stream,
		ConsumerGroup: group,
		DLQTopic:      dlq,
		Redis: eventbus.RedisConfig{
			Addr:   mr.Addr(),
			Stream: stream,
			Group:  group,
		},
	})
	if err != nil {
		cancel()
		t.Fatalf("new bus: %v", err)
	}
	return bus.(*redisBus), cancel
}

// TestRedisFailedHandlerIsRedelivered reproduces MASS-0185: an error returned
// by the handler used to leave the message stranded in the PEL forever because
// consume only ever reads new entries with ">". The message must now be
// requeued and delivered again until it eventually succeeds.
func TestRedisFailedHandlerIsRedelivered(t *testing.T) {
	bus, cancel := newTestBus(t, "loza.test.retry", "loza-test-retry-group", "")
	defer cancel()
	defer bus.Close(context.Background())

	ctx, timeout := context.WithTimeout(context.Background(), 10*time.Second)
	defer timeout()

	var calls atomic.Int32
	var once sync.Once
	done := make(chan struct{})
	handler := func(context.Context, eventbus.Message) error {
		if calls.Add(1) < maxRedisDeliveryAttempts {
			return errors.New("transient handler failure")
		}
		once.Do(func() { close(done) })
		return nil
	}
	if err := bus.Subscribe(ctx, "loza.test.retry", "loza-test-retry-group", handler); err != nil {
		t.Fatalf("subscribe: %v", err)
	}

	env := eventbus.Envelope{ID: "redis-retry-1", Event: "test.retry", Timestamp: time.Now(), Body: []byte(`{"x":1}`)}
	if err := bus.Publish(ctx, "loza.test.retry", []eventbus.Envelope{env}); err != nil {
		t.Fatalf("publish: %v", err)
	}

	select {
	case <-done:
	case <-ctx.Done():
		t.Fatalf("message was not redelivered to the handler (calls=%d)", calls.Load())
	}
	if got := calls.Load(); got < maxRedisDeliveryAttempts {
		t.Fatalf("handler called %d times, want at least %d (no redelivery occurred)", got, maxRedisDeliveryAttempts)
	}
}

// TestRedisFailedHandlerIsDeadLettered verifies that a permanently failing
// message is moved to the DLQ after the retry budget is exhausted, and that
// the original pending entry is acknowledged rather than left in the PEL.
func TestRedisFailedHandlerIsDeadLettered(t *testing.T) {
	const (
		stream = "loza.test.dlq"
		group  = "loza-test-dlq-group"
		dlq    = "loza.test.dlq.sink"
	)
	bus, cancel := newTestBus(t, stream, group, dlq)
	defer cancel()
	defer bus.Close(context.Background())

	ctx, timeout := context.WithTimeout(context.Background(), 10*time.Second)
	defer timeout()

	handlerErr := errors.New("permanent handler failure")
	if err := bus.Subscribe(ctx, stream, group, func(context.Context, eventbus.Message) error {
		return handlerErr
	}); err != nil {
		t.Fatalf("subscribe: %v", err)
	}

	env := eventbus.Envelope{ID: "redis-dlq-1", Event: "test.dlq", Timestamp: time.Now(), Body: []byte(`{"x":1}`)}
	if err := bus.Publish(ctx, stream, []eventbus.Envelope{env}); err != nil {
		t.Fatalf("publish: %v", err)
	}

	var dlqMsgs []goredis.XMessage
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		msgs, err := bus.client.XRange(ctx, dlq, "-", "+").Result()
		if err != nil {
			t.Fatalf("read dlq: %v", err)
		}
		if len(msgs) > 0 {
			dlqMsgs = msgs
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if len(dlqMsgs) == 0 {
		t.Fatal("failing message was never moved to the DLQ")
	}

	body, ok := dlqMsgs[0].Values["body"].(string)
	if !ok {
		t.Fatalf("DLQ message has no body: %#v", dlqMsgs[0].Values)
	}
	var got eventbus.Envelope
	if err := json.Unmarshal([]byte(body), &got); err != nil {
		t.Fatalf("unmarshal dlq body: %v", err)
	}
	if got.ID != env.ID {
		t.Errorf("DLQ envelope ID = %q, want %q", got.ID, env.ID)
	}
	if got.Attempts < maxRedisDeliveryAttempts {
		t.Errorf("DLQ envelope attempts = %d, want >= %d", got.Attempts, maxRedisDeliveryAttempts)
	}
	if reason := got.Headers["dlq_reason"]; reason != handlerErr.Error() {
		t.Errorf("DLQ reason = %q, want %q", reason, handlerErr.Error())
	}

	pending, err := bus.client.XPending(ctx, stream, group).Result()
	if err != nil {
		t.Fatalf("xpending: %v", err)
	}
	if pending.Count != 0 {
		t.Errorf("original stream has %d pending entries, want 0", pending.Count)
	}
}

// TestRedisMessageNackRequeues verifies that Nack actually releases the entry
// so the message is redelivered, instead of being a no-op.
func TestRedisMessageNackRequeues(t *testing.T) {
	const (
		stream = "loza.test.nack"
		group  = "loza-test-nack-group"
	)
	bus, cancel := newTestBus(t, stream, group, "")
	defer cancel()
	defer bus.Close(context.Background())

	ctx, timeout := context.WithTimeout(context.Background(), 10*time.Second)
	defer timeout()

	var calls atomic.Int32
	var once sync.Once
	done := make(chan struct{})
	handler := func(hCtx context.Context, msg eventbus.Message) error {
		if calls.Add(1) == 1 {
			return msg.Nack(hCtx, errors.New("explicit nack"))
		}
		once.Do(func() { close(done) })
		return msg.Ack(hCtx)
	}
	if err := bus.Subscribe(ctx, stream, group, handler); err != nil {
		t.Fatalf("subscribe: %v", err)
	}

	env := eventbus.Envelope{ID: "redis-nack-1", Event: "test.nack", Timestamp: time.Now(), Body: []byte(`{"x":1}`)}
	if err := bus.Publish(ctx, stream, []eventbus.Envelope{env}); err != nil {
		t.Fatalf("publish: %v", err)
	}

	select {
	case <-done:
	case <-ctx.Done():
		t.Fatalf("nacked message was not redelivered (calls=%d)", calls.Load())
	}
	if got := calls.Load(); got < 2 {
		t.Fatalf("handler called %d times, want at least 2 after Nack", got)
	}
}

func TestRedisActiveMessageClaimHeartbeatPreventsReclaim(t *testing.T) {
	const (
		stream = "loza.test.active-claim"
		group  = "loza-test-active-claim-group"
	)
	server := miniredis.RunT(t)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	newBus := func() *redisBus {
		bus, err := New(ctx, eventbus.Config{
			Type:          "redis",
			Topic:         stream,
			ConsumerGroup: group,
			Redis: eventbus.RedisConfig{
				Addr:   server.Addr(),
				Stream: stream,
				Group:  group,
			},
		})
		if err != nil {
			t.Fatalf("new bus: %v", err)
		}
		return bus.(*redisBus)
	}
	first, second := newBus(), newBus()
	defer first.Close(context.Background())
	defer second.Close(context.Background())
	for _, bus := range []*redisBus{first, second} {
		bus.pendingClaimIdle = 100 * time.Millisecond
		bus.pendingClaimInterval = 10 * time.Millisecond
		bus.claimHeartbeatInterval = 10 * time.Millisecond
	}

	firstStarted := make(chan struct{}, 1)
	releaseFirst := make(chan struct{})
	firstReturned := make(chan struct{}, 1)
	firstHandledSecond := make(chan struct{}, 1)
	firstHandler := func(handlerCtx context.Context, msg eventbus.Message) error {
		switch msg.(*redisMessage).env.ID {
		case "redis-active-claim-1":
			select {
			case firstStarted <- struct{}{}:
			default:
			}
			select {
			case <-releaseFirst:
				firstReturned <- struct{}{}
			case <-handlerCtx.Done():
				return handlerCtx.Err()
			}
		case "redis-active-claim-2":
			select {
			case firstHandledSecond <- struct{}{}:
			default:
			}
		}
		return nil
	}
	if err := first.Subscribe(ctx, stream, group, firstHandler); err != nil {
		t.Fatalf("subscribe first consumer: %v", err)
	}
	envelopes := []eventbus.Envelope{
		{
			ID: "redis-active-claim-1", Event: "test.active-claim",
			Timestamp: time.Now(), Body: []byte(`{"x":1}`),
		},
		{
			ID: "redis-active-claim-2", Event: "test.active-claim",
			Timestamp: time.Now(), Body: []byte(`{"x":2}`),
		},
	}
	if err := first.Publish(ctx, stream, envelopes); err != nil {
		t.Fatalf("publish: %v", err)
	}
	select {
	case <-firstStarted:
	case <-time.After(5 * time.Second):
		t.Fatal("first consumer did not start handling the first message")
	}

	firstHandledBySecond := make(chan struct{}, 1)
	secondHandledSecond := make(chan struct{}, 1)
	secondHandler := func(_ context.Context, msg eventbus.Message) error {
		switch msg.(*redisMessage).env.ID {
		case "redis-active-claim-1":
			select {
			case firstHandledBySecond <- struct{}{}:
			default:
			}
		case "redis-active-claim-2":
			select {
			case secondHandledSecond <- struct{}{}:
			default:
			}
		}
		return nil
	}
	if err := second.Subscribe(ctx, stream, group, secondHandler); err != nil {
		t.Fatalf("subscribe second consumer: %v", err)
	}
	select {
	case <-firstHandledBySecond:
		t.Fatal("second consumer reclaimed the message with an active handler")
	case <-secondHandledSecond:
	case <-time.After(redisReadBlock + 250*time.Millisecond):
		t.Fatal("second consumer did not receive the available second message")
	}
	select {
	case <-firstHandledBySecond:
		t.Fatal("second consumer reclaimed the message with an active handler")
	default:
	}

	close(releaseFirst)
	select {
	case <-firstReturned:
	case <-time.After(time.Second):
		t.Fatal("first consumer did not finish after release")
	}
	select {
	case <-firstHandledSecond:
		t.Fatal("first consumer processed a buffered copy after another consumer handled it")
	case <-time.After(100 * time.Millisecond):
	}
}

func TestRedisClaimRenewalFailureCancelsHandlerAndLeavesMessagePending(t *testing.T) {
	const (
		stream = "loza.test.claim-renewal-failure"
		group  = "loza-test-claim-renewal-failure-group"
	)
	server := miniredis.RunT(t)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	bus, err := New(ctx, eventbus.Config{
		Type:          "redis",
		Topic:         stream,
		ConsumerGroup: group,
		Redis: eventbus.RedisConfig{
			Addr:   server.Addr(),
			Stream: stream,
			Group:  group,
		},
	})
	if err != nil {
		t.Fatalf("new bus: %v", err)
	}
	redisBus := bus.(*redisBus)
	redisBus.claimHeartbeatInterval = 10 * time.Millisecond
	defer redisBus.Close(context.Background())

	handlerStarted := make(chan struct{}, 1)
	handlerCanceled := make(chan struct{}, 1)
	secondHandlerStarted := make(chan struct{}, 1)
	releaseFirst := make(chan struct{}, 1)
	releaseSecond := make(chan struct{}, 1)
	defer func() {
		select {
		case releaseFirst <- struct{}{}:
		default:
		}
	}()
	defer func() {
		select {
		case releaseSecond <- struct{}{}:
		default:
		}
	}()
	var firstCalls atomic.Int32
	const (
		firstID  = "redis-claim-renewal-failure-1"
		secondID = "redis-claim-renewal-failure-2"
	)
	handler := func(handlerCtx context.Context, msg eventbus.Message) error {
		switch msg.Envelope().ID {
		case firstID:
			if firstCalls.Add(1) == 1 {
				handlerStarted <- struct{}{}
				<-handlerCtx.Done()
				handlerCanceled <- struct{}{}
				<-releaseFirst
				return handlerCtx.Err()
			}
		case secondID:
			secondHandlerStarted <- struct{}{}
			<-releaseSecond
		}
		return nil
	}
	if err := redisBus.Subscribe(ctx, stream, group, handler); err != nil {
		t.Fatalf("subscribe: %v", err)
	}
	env := eventbus.Envelope{
		ID: firstID, Event: "test.claim-renewal-failure",
		Timestamp: time.Now(), Body: []byte(`{"x":1}`),
	}
	if err := redisBus.Publish(ctx, stream, []eventbus.Envelope{env}); err != nil {
		t.Fatalf("publish first message: %v", err)
	}
	select {
	case <-handlerStarted:
	case <-time.After(5 * time.Second):
		t.Fatal("handler did not start")
	}

	server.SetError("ERR simulated Redis renewal failure")
	select {
	case <-handlerCanceled:
	case <-time.After(redisNackTimeout + time.Second):
		t.Fatal("handler continued after its Redis claim could not be renewed")
	}
	server.SetError("")
	second := eventbus.Envelope{
		ID: secondID, Event: "test.claim-renewal-failure",
		Timestamp: time.Now(), Body: []byte(`{"x":2}`),
	}
	if err := redisBus.Publish(ctx, stream, []eventbus.Envelope{second}); err != nil {
		t.Fatalf("publish second message: %v", err)
	}
	releaseFirst <- struct{}{}
	select {
	case <-secondHandlerStarted:
	case <-time.After(redisNackTimeout + 2*time.Second):
		t.Fatal("second handler did not start")
	}

	pending, err := redisBus.client.XPending(ctx, stream, group).Result()
	if err != nil {
		t.Fatalf("inspect pending entries: %v", err)
	}
	if pending.Count != 2 {
		t.Fatalf("pending count = %d, want 2 (abandoned message and active second message)", pending.Count)
	}
	releaseSecond <- struct{}{}
}

func TestRedisClosingGuardsPublishAndFailMessage(t *testing.T) {
	const (
		stream = "loza.test.closing-guard"
		group  = "loza-test-closing-guard-group"
		dlq    = "loza.test.closing-guard.dlq"
	)
	bus, cancel := newTestBus(t, stream, group, dlq)
	defer cancel()
	defer bus.Close(context.Background())

	ctx, timeout := context.WithTimeout(context.Background(), 5*time.Second)
	defer timeout()

	env := eventbus.Envelope{
		ID:        "closing-guard-1",
		Event:     "test.closing",
		Timestamp: time.Now().UTC(),
		Body:      []byte(`{"x":1}`),
	}
	if err := bus.Publish(ctx, stream, []eventbus.Envelope{env}); err != nil {
		t.Fatalf("publish initial message: %v", err)
	}

	streams, err := bus.client.XReadGroup(ctx, &goredis.XReadGroupArgs{
		Group:    group,
		Consumer: "consumer-1",
		Streams:  []string{stream, ">"},
		Count:    1,
	}).Result()
	if err != nil {
		t.Fatalf("read initial message: %v", err)
	}
	if len(streams) != 1 || len(streams[0].Messages) != 1 {
		t.Fatalf("expected 1 message from XReadGroup, got %#v", streams)
	}
	streamID := streams[0].Messages[0].ID

	// Simulate an in-flight Close where closing is set before closed.
	bus.closing.Store(true)

	if err := bus.publish(ctx, stream, []eventbus.Envelope{env}); !errors.Is(err, eventbus.ErrBusClosed) {
		t.Fatalf("publish while closing = %v, want %v", err, eventbus.ErrBusClosed)
	}
	if err := bus.failMessage(ctx, stream, group, streamID, env, errors.New("handler interrupted")); !errors.Is(err, eventbus.ErrBusClosed) {
		t.Fatalf("failMessage (requeue) while closing = %v, want %v", err, eventbus.ErrBusClosed)
	}
	dlqEnv := env
	dlqEnv.Attempts = maxRedisDeliveryAttempts
	if err := bus.failMessage(ctx, stream, group, streamID, dlqEnv, errors.New("handler interrupted")); !errors.Is(err, eventbus.ErrBusClosed) {
		t.Fatalf("failMessage (DLQ) while closing = %v, want %v", err, eventbus.ErrBusClosed)
	}

	streamLen, err := bus.client.XLen(ctx, stream).Result()
	if err != nil {
		t.Fatalf("stream length: %v", err)
	}
	if streamLen != 1 {
		t.Fatalf("stream length = %d, want 1 (no XAdd while closing)", streamLen)
	}
	dlqLen, err := bus.client.XLen(ctx, dlq).Result()
	if err != nil {
		t.Fatalf("dlq length: %v", err)
	}
	if dlqLen != 0 {
		t.Fatalf("dlq length = %d, want 0 (no DLQ XAdd while closing)", dlqLen)
	}
	pending, err := bus.client.XPending(ctx, stream, group).Result()
	if err != nil {
		t.Fatalf("xpending: %v", err)
	}
	if pending.Count != 1 {
		t.Fatalf("pending count = %d, want 1 (no XAck while closing)", pending.Count)
	}
}

func TestRedisSilentLeaseLossCancelsHandlerAndSkipsAckNack(t *testing.T) {
	const (
		stream = "loza.test.silent-lease-loss"
		group  = "loza-test-silent-lease-loss-group"
		dlq    = "loza.test.silent-lease-loss.dlq"
	)
	bus, cancel := newTestBus(t, stream, group, dlq)
	defer cancel()
	defer bus.Close(context.Background())

	bus.claimHeartbeatInterval = 15 * time.Millisecond

	ctx, timeout := context.WithTimeout(context.Background(), 5*time.Second)
	defer timeout()

	handlerStarted := make(chan string, 1)
	handlerCanceled := make(chan struct{}, 1)
	secondHandled := make(chan struct{}, 1)

	handler := func(handlerCtx context.Context, msg eventbus.Message) error {
		switch msg.Envelope().ID {
		case "silent-lease-loss-1":
			handlerStarted <- msg.(*redisMessage).streamID
			<-handlerCtx.Done()
			handlerCanceled <- struct{}{}
			return errors.New("handler aborted after lease loss")
		case "silent-lease-loss-2":
			secondHandled <- struct{}{}
			return nil
		default:
			return nil
		}
	}

	if err := bus.Subscribe(ctx, stream, group, handler); err != nil {
		t.Fatalf("subscribe: %v", err)
	}

	env := eventbus.Envelope{
		ID:        "silent-lease-loss-1",
		Event:     "test.silent-lease-loss",
		Timestamp: time.Now().UTC(),
		Body:      []byte(`{"x":1}`),
	}
	if err := bus.Publish(ctx, stream, []eventbus.Envelope{env}); err != nil {
		t.Fatalf("publish: %v", err)
	}

	var streamID string
	select {
	case streamID = <-handlerStarted:
	case <-ctx.Done():
		t.Fatal("handler did not start")
	}

	// Externally acknowledge the pending entry so it disappears from the PEL.
	// Subsequent XClaimJustID renewals return an empty ID slice with nil error.
	if err := bus.client.XAck(ctx, stream, group, streamID).Err(); err != nil {
		t.Fatalf("external XAck: %v", err)
	}

	select {
	case <-handlerCanceled:
	case <-time.After(2 * time.Second):
		t.Fatal("keepClaimAlive did not cancel handlerCtx after silent lease loss")
	}

	// Publish a second message and wait for the consumer to handle it. Once
	// delivered, the first message's handleMessage call has definitely exited
	// while the bus was still open, proving leaseLost skipped Nack/Ack.
	second := eventbus.Envelope{
		ID:        "silent-lease-loss-2",
		Event:     "test.silent-lease-loss",
		Timestamp: time.Now().UTC(),
		Body:      []byte(`{"x":2}`),
	}
	if err := bus.Publish(ctx, stream, []eventbus.Envelope{second}); err != nil {
		t.Fatalf("publish second message: %v", err)
	}
	select {
	case <-secondHandled:
	case <-time.After(2 * time.Second):
		t.Fatal("second message was not handled after lease loss")
	}

	streamLen, err := bus.client.XLen(ctx, stream).Result()
	if err != nil {
		t.Fatalf("stream length: %v", err)
	}
	if streamLen != 2 {
		t.Fatalf("stream length = %d, want 2 (lease loss must skip Nack/requeue)", streamLen)
	}
	dlqLen, err := bus.client.XLen(ctx, dlq).Result()
	if err != nil {
		t.Fatalf("dlq length: %v", err)
	}
	if dlqLen != 0 {
		t.Fatalf("dlq length = %d, want 0 (lease loss must skip DLQ)", dlqLen)
	}
}

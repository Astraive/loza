package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"reflect"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	collectorevent "github.com/astraive/loza/collector/internal/event"
	"github.com/astraive/loza/collector/internal/eventbus"
	"github.com/astraive/loza/collector/internal/eventbus/memory"
	redisadapter "github.com/astraive/loza/collector/internal/eventbus/redis"
	"github.com/astraive/loza/collector/internal/processing"
	goredis "github.com/redis/go-redis/v9"
)

// capturingBus records the handler passed to Subscribe so tests can invoke it
// directly with a caller-controlled context, mirroring how the redis and kafka
// adapters call handlers with their subscription context.
type capturingBus struct {
	handler eventbus.Handler
}

func (b *capturingBus) Publish(context.Context, string, []eventbus.Envelope) error { return nil }

func (b *capturingBus) Subscribe(_ context.Context, _ string, _ string, h eventbus.Handler) error {
	b.handler = h
	return nil
}

func (b *capturingBus) Close(context.Context) error { return nil }

func (b *capturingBus) Health(context.Context) eventbus.Health { return eventbus.Health{OK: true} }

type fakeMessage struct {
	env     eventbus.Envelope
	acked   bool
	ackCnt  int
	nacked  bool
	nackCnt int
	nackErr error
}

func (m *fakeMessage) ID() string                  { return m.env.ID }
func (m *fakeMessage) Topic() string               { return "topic" }
func (m *fakeMessage) Envelope() eventbus.Envelope { return m.env }
func (m *fakeMessage) Ack(context.Context) error {
	m.acked = true
	m.ackCnt++
	return nil
}
func (m *fakeMessage) Nack(_ context.Context, err error) error {
	m.nacked = true
	m.nackCnt++
	m.nackErr = err
	return nil
}

// registerHandler drives Poll once to install the subscription handler. A very
// short timeout makes Poll return on its deadline without producing records.
func registerHandler(t *testing.T, r *eventbusQueueReader, bus *capturingBus) eventbus.Handler {
	t.Helper()
	if _, err := r.Poll(context.Background(), time.Millisecond); err != nil {
		t.Fatalf("initial Poll: %v", err)
	}
	if bus.handler == nil {
		t.Fatal("subscription handler was not registered")
	}
	return bus.handler
}

func TestEventbusHandlerSendsWhenBufferHasRoom(t *testing.T) {
	bus := &capturingBus{}
	r := newEventbusQueueReader(bus, "topic", "group")
	handler := registerHandler(t, r, bus)

	body := []byte(`{"event":"checkout"}`)
	msg := &fakeMessage{env: eventbus.Envelope{ID: "m1", Body: body}}
	done := make(chan error, 1)
	go func() {
		done <- handler(context.Background(), msg)
	}()

	select {
	case rec := <-r.ch:
		body[0] = 'x'
		if !bytes.Equal(rec.value, []byte(`{"event":"checkout"}`)) {
			t.Fatalf("record value = %q, want original event body", rec.value)
		}
		select {
		case err := <-done:
			t.Fatalf("handler returned before worker commit: %v", err)
		default:
		}
		if err := rec.commit(context.Background()); err != nil {
			t.Fatalf("commit: %v", err)
		}
		if !msg.acked {
			t.Fatal("record commit did not acknowledge the bus message")
		}
		select {
		case err := <-done:
			if err != nil {
				t.Fatalf("handler returned an error after commit: %v", err)
			}
		case <-time.After(time.Second):
			t.Fatal("handler did not return after worker commit")
		}
	case <-time.After(time.Second):
		t.Fatal("handler did not enqueue a record")
	}
}

type payloadCaptureSink struct {
	payload []byte
}

func (*payloadCaptureSink) Name() string { return "payload_capture" }

func (s *payloadCaptureSink) WriteEvent(_ context.Context, payload []byte, _ *collectorevent.Event) error {
	s.payload = append(s.payload[:0], payload...)
	return nil
}

func (*payloadCaptureSink) Flush(context.Context) error { return nil }
func (*payloadCaptureSink) Close(context.Context) error { return nil }

func TestWorkerEventBusPreservesOriginalPayload(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()

	bus, err := memory.New(ctx, eventbus.Config{})
	if err != nil {
		t.Fatalf("new memory bus: %v", err)
	}
	reader := newEventbusQueueReader(bus, "events", "worker")
	defer func() {
		if err := reader.Close(); err != nil {
			t.Errorf("close reader: %v", err)
		}
	}()
	if records, err := reader.Poll(ctx, 200*time.Millisecond); err != nil {
		t.Fatalf("subscribe reader: %v", err)
	} else if len(records) != 0 {
		t.Fatalf("records before publish = %d, want 0", len(records))
	}

	original := []byte(`{"event_id":"evt-1","event":"checkout","service":"shop","timestamp":"2026-01-01T00:00:00Z","duration_ms":12,"attrs":{"amount":42}}`)
	err = bus.Publish(ctx, "events", []eventbus.Envelope{{
		ID:        "evt-1",
		Event:     "checkout",
		Service:   "shop",
		Timestamp: time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC),
		Body:      original,
	}})
	if err != nil {
		t.Fatalf("publish event: %v", err)
	}
	records, err := reader.Poll(ctx, time.Second)
	if err != nil {
		t.Fatalf("poll event: %v", err)
	}
	if len(records) != 1 {
		t.Fatalf("records = %d, want 1", len(records))
	}

	sink := &payloadCaptureSink{}
	processor, err := processing.New(processing.Config{}, sink, nil, nil, nil)
	if err != nil {
		t.Fatalf("new processor: %v", err)
	}
	defer func() {
		if err := processor.Close(); err != nil {
			t.Errorf("close processor: %v", err)
		}
	}()
	state := &workerState{processor: processor}
	state.handleRecord(ctx, records[0])

	var want, got map[string]any
	if err := json.Unmarshal(original, &want); err != nil {
		t.Fatalf("unmarshal original event: %v", err)
	}
	if err := json.Unmarshal(sink.payload, &got); err != nil {
		t.Fatalf("unmarshal sink payload %q: %v", sink.payload, err)
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("sink payload = %s, want original event %s", sink.payload, original)
	}
}

func TestRedisWorkerAcknowledgmentWaitsForCommit(t *testing.T) {
	const (
		stream = "loza.worker.ack"
		group  = "loza-worker-ack-test"
	)
	mr := miniredis.RunT(t)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	bus, err := redisadapter.New(ctx, eventbus.Config{
		Type:          "redis",
		Topic:         stream,
		ConsumerGroup: group,
		Redis: eventbus.RedisConfig{
			Addr:   mr.Addr(),
			Stream: stream,
			Group:  group,
		},
	})
	if err != nil {
		t.Fatalf("new Redis bus: %v", err)
	}
	reader := newEventbusQueueReader(bus, stream, group)
	defer func() {
		if err := reader.Close(); err != nil {
			t.Errorf("close reader: %v", err)
		}
	}()
	client := goredis.NewClient(&goredis.Options{Addr: mr.Addr()})
	defer func() {
		if err := client.Close(); err != nil {
			t.Errorf("close Redis client: %v", err)
		}
	}()

	if records, err := reader.Poll(ctx, 50*time.Millisecond); err != nil {
		t.Fatalf("subscribe reader: %v", err)
	} else if len(records) != 0 {
		t.Fatalf("records before publish = %d, want 0", len(records))
	}
	err = bus.Publish(ctx, stream, []eventbus.Envelope{{
		ID:        "worker-ack-1",
		Event:     "checkout",
		Timestamp: time.Now().UTC(),
		Body:      []byte(`{"event":"checkout"}`),
	}})
	if err != nil {
		t.Fatalf("publish event: %v", err)
	}
	records, err := reader.Poll(ctx, time.Second)
	if err != nil {
		t.Fatalf("poll event: %v", err)
	}
	if len(records) != 1 {
		t.Fatalf("records = %d, want 1", len(records))
	}

	pending, err := client.XPending(ctx, stream, group).Result()
	if err != nil {
		t.Fatalf("pending before worker commit: %v", err)
	}
	if pending.Count != 1 {
		t.Fatalf("pending before worker commit = %d, want 1", pending.Count)
	}
	if err := records[0].commit(ctx); err != nil {
		t.Fatalf("worker commit: %v", err)
	}
	pending, err = client.XPending(ctx, stream, group).Result()
	if err != nil {
		t.Fatalf("pending after worker commit: %v", err)
	}
	if pending.Count != 0 {
		t.Fatalf("pending after worker commit = %d, want 0", pending.Count)
	}
}

func TestRedisWorkerCloseLeavesUncommittedMessageRecoverable(t *testing.T) {
	const (
		stream = "loza.worker.shutdown"
		group  = "loza-worker-shutdown-test"
	)
	mr := miniredis.RunT(t)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	cfg := eventbus.Config{
		Type:          "redis",
		Topic:         stream,
		ConsumerGroup: group,
		Redis: eventbus.RedisConfig{
			Addr:   mr.Addr(),
			Stream: stream,
			Group:  group,
		},
	}
	newBus := func() eventbus.Bus {
		bus, err := redisadapter.New(ctx, cfg)
		if err != nil {
			t.Fatalf("new Redis bus: %v", err)
		}
		return bus
	}

	bus := newBus()
	reader := newEventbusQueueReader(bus, stream, group)
	defer func() {
		if err := reader.Close(); err != nil {
			t.Errorf("close reader: %v", err)
		}
	}()
	client := goredis.NewClient(&goredis.Options{Addr: mr.Addr()})
	defer func() {
		if err := client.Close(); err != nil {
			t.Errorf("close Redis client: %v", err)
		}
	}()

	if records, err := reader.Poll(ctx, 50*time.Millisecond); err != nil {
		t.Fatalf("subscribe reader: %v", err)
	} else if len(records) != 0 {
		t.Fatalf("records before publish = %d, want 0", len(records))
	}
	body := []byte(`{"event":"shutdown"}`)
	if err := bus.Publish(ctx, stream, []eventbus.Envelope{{
		ID:        "worker-shutdown-1",
		Event:     "shutdown",
		Timestamp: time.Now().UTC(),
		Body:      body,
	}}); err != nil {
		t.Fatalf("publish event: %v", err)
	}
	records, err := reader.Poll(ctx, time.Second)
	if err != nil {
		t.Fatalf("poll event: %v", err)
	}
	if len(records) != 1 {
		t.Fatalf("records = %d, want 1", len(records))
	}

	if err := reader.Close(); err != nil {
		t.Fatalf("close reader with an uncommitted record: %v", err)
	}
	pending, err := client.XPending(ctx, stream, group).Result()
	if err != nil {
		t.Fatalf("pending after reader close: %v", err)
	}
	if pending.Count != 1 {
		t.Fatalf("pending after reader close = %d, want 1 for recovery", pending.Count)
	}
	length, err := client.XLen(ctx, stream).Result()
	if err != nil {
		t.Fatalf("stream length after reader close: %v", err)
	}
	if length != 1 {
		t.Fatalf("stream length after reader close = %d, want 1 without a retry copy", length)
	}

	mr.SetTime(time.Now().Add(time.Hour))
	retryReader := newEventbusQueueReader(newBus(), stream, group)
	defer func() {
		if err := retryReader.Close(); err != nil {
			t.Errorf("close retry reader: %v", err)
		}
	}()
	retried, err := retryReader.Poll(ctx, time.Second)
	if err != nil {
		t.Fatalf("poll recovered event: %v", err)
	}
	if len(retried) != 1 {
		t.Fatalf("recovered records = %d, want 1", len(retried))
	}
	if !bytes.Equal(retried[0].value, body) {
		t.Fatalf("recovered payload = %s, want %s", retried[0].value, body)
	}
	if err := retried[0].commit(ctx); err != nil {
		t.Fatalf("commit recovered event: %v", err)
	}
	pending, err = client.XPending(ctx, stream, group).Result()
	if err != nil {
		t.Fatalf("pending after retry commit: %v", err)
	}
	if pending.Count != 0 {
		t.Fatalf("pending after retry commit = %d, want 0", pending.Count)
	}
}

func TestEventbusHandlerUnblocksOnReaderCloseBeforeCommit(t *testing.T) {
	bus := &capturingBus{}
	r := newEventbusQueueReader(bus, "topic", "group")
	handler := registerHandler(t, r, bus)

	done := make(chan error, 1)
	go func() {
		done <- handler(context.Background(), &fakeMessage{env: eventbus.Envelope{ID: "m1"}})
	}()
	select {
	case <-r.ch:
	case <-time.After(time.Second):
		t.Fatal("handler did not enqueue a record")
	}
	select {
	case err := <-done:
		t.Fatalf("handler returned before commit: %v", err)
	default:
	}

	if err := r.Close(); err != nil {
		t.Fatalf("close reader: %v", err)
	}
	select {
	case err := <-done:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("handler error = %v, want context.Canceled", err)
		}
	case <-time.After(time.Second):
		t.Fatal("handler did not unblock after reader close")
	}
}

func TestEventbusHandlerUnblocksOnCancelWhenBufferFull(t *testing.T) {
	bus := &capturingBus{}
	r := newEventbusQueueReader(bus, "topic", "group")
	handler := registerHandler(t, r, bus)

	// Fill the fixed-size buffer so the handler's send cannot complete.
	for i := 0; i < cap(r.ch); i++ {
		r.ch <- queueRecord{}
	}

	hCtx, cancel := context.WithCancel(context.Background())
	defer cancel()

	done := make(chan error, 1)
	go func() {
		done <- handler(hCtx, &fakeMessage{env: eventbus.Envelope{ID: "m2"}})
	}()

	// With an unconditional send this goroutine blocks here forever.
	select {
	case err := <-done:
		t.Fatalf("handler returned before cancellation: %v", err)
	case <-time.After(50 * time.Millisecond):
	}

	// Cancellation (e.g. from Close) must unblock the handler and surface an
	// error so the adapter can Nack / redeliver the message.
	cancel()
	select {
	case err := <-done:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("expected context.Canceled, got %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("handler did not unblock after context cancellation")
	}
}

type observedMemoryBus struct {
	eventbus.Bus
	entered  chan struct{}
	finished chan struct{}
}

func (b *observedMemoryBus) Subscribe(ctx context.Context, topic, group string, handler eventbus.Handler) error {
	return b.Bus.Subscribe(ctx, topic, group, func(handlerCtx context.Context, msg eventbus.Message) error {
		select {
		case b.entered <- struct{}{}:
		default:
		}
		defer func() {
			select {
			case b.finished <- struct{}{}:
			default:
			}
		}()
		return handler(handlerCtx, msg)
	})
}

func TestMemoryBusReaderCloseUnblocksFullBuffer(t *testing.T) {
	actual, err := memory.New(context.Background(), eventbus.Config{})
	if err != nil {
		t.Fatalf("new memory bus: %v", err)
	}
	bus := &observedMemoryBus{
		Bus:      actual,
		entered:  make(chan struct{}, 1),
		finished: make(chan struct{}, 1),
	}
	reader := newEventbusQueueReader(bus, "ordinary-events", "worker")
	reader.ch = make(chan queueRecord, 1)
	t.Cleanup(func() {
		if err := reader.Close(); err != nil {
			t.Errorf("close reader: %v", err)
		}
	})

	if _, err := reader.Poll(context.Background(), time.Millisecond); err != nil {
		t.Fatalf("initial poll: %v", err)
	}
	reader.ch <- queueRecord{value: []byte("queued-record")}
	if err := actual.Publish(context.Background(), "ordinary-events", []eventbus.Envelope{{
		ID:    "ordinary-event",
		Event: "example.event",
	}}); err != nil {
		t.Fatalf("publish event: %v", err)
	}

	select {
	case <-bus.entered:
	case <-time.After(time.Second):
		t.Fatal("memory-bus handler was not entered")
	}
	select {
	case <-bus.finished:
		t.Fatal("handler returned while the reader queue was full")
	case <-time.After(10 * time.Millisecond):
	}

	if err := reader.Close(); err != nil {
		t.Fatalf("close reader: %v", err)
	}
	select {
	case <-bus.finished:
	case <-time.After(time.Second):
		t.Fatal("reader Close did not unblock the memory-bus handler")
	}
}

func TestEventbusHandlerSettlesOnNackAtMostOnce(t *testing.T) {
	bus := &capturingBus{}
	r := newEventbusQueueReader(bus, "topic", "group")
	handler := registerHandler(t, r, bus)

	msg := &fakeMessage{env: eventbus.Envelope{ID: "m-nack", Body: []byte(`{"event":"fail"}`)}}
	done := make(chan error, 1)
	go func() {
		done <- handler(context.Background(), msg)
	}()

	var rec queueRecord
	select {
	case rec = <-r.ch:
	case <-time.After(time.Second):
		t.Fatal("handler did not enqueue a record")
	}

	cause := errors.New("sink unavailable")
	if err := rec.nack(context.Background(), cause); err != nil {
		t.Fatalf("nack: %v", err)
	}
	// Second settlement attempt (commit or nack) must be a no-op and must not block.
	if err := rec.commit(context.Background()); err != nil {
		t.Fatalf("second settlement commit: %v", err)
	}
	if err := rec.nack(context.Background(), errors.New("duplicate")); err != nil {
		t.Fatalf("second settlement nack: %v", err)
	}

	if msg.ackCnt != 0 {
		t.Fatalf("msg.Ack called %d times, want 0", msg.ackCnt)
	}
	if msg.nackCnt != 1 {
		t.Fatalf("msg.Nack called %d times, want 1", msg.nackCnt)
	}
	if !errors.Is(msg.nackErr, cause) {
		t.Fatalf("msg.Nack error = %v, want %v", msg.nackErr, cause)
	}

	select {
	case err := <-done:
		if !errors.Is(err, cause) {
			t.Fatalf("handler error = %v, want %v", err, cause)
		}
	case <-time.After(time.Second):
		t.Fatal("handler did not unblock after nack")
	}
}

func TestMemoryBusWorkerNackRedeliversAndRecovers(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()

	bus, err := memory.New(ctx, eventbus.Config{
		Memory: eventbus.MemoryConfig{MaxRetries: 2},
	})
	if err != nil {
		t.Fatalf("new memory bus: %v", err)
	}
	reader := newEventbusQueueReader(bus, "events", "worker")
	defer func() {
		if err := reader.Close(); err != nil {
			t.Errorf("close reader: %v", err)
		}
	}()
	if _, err := reader.Poll(ctx, 50*time.Millisecond); err != nil {
		t.Fatalf("initial poll: %v", err)
	}

	if err := bus.Publish(ctx, "events", []eventbus.Envelope{{
		ID:   "evt-retry-1",
		Body: []byte(`{"event":"checkout"}`),
	}}); err != nil {
		t.Fatalf("publish: %v", err)
	}

	attempts := 0
	sink := &testSink{
		writeFn: func(context.Context, []byte, *collectorevent.Event) error {
			attempts++
			if attempts == 1 {
				return errors.New("temporary sink outage")
			}
			return nil
		},
	}
	processor, err := processing.New(processing.Config{
		DeliveryPolicy:      "require_primary",
		ValidateJSONObjects: true,
	}, sink, nil, nil, nil)
	if err != nil {
		t.Fatalf("new processor: %v", err)
	}
	defer func() { _ = processor.Close() }()

	state := &workerState{processor: processor}

	// First delivery fails and nacks; memory bus must unblock and redeliver.
	firstBatch, err := reader.Poll(ctx, time.Second)
	if err != nil || len(firstBatch) != 1 {
		t.Fatalf("first poll: len=%d err=%v, want len=1", len(firstBatch), err)
	}
	if outcome := state.handleRecord(ctx, firstBatch[0]); outcome != recordNacked {
		t.Fatalf("first outcome = %v, want recordNacked", outcome)
	}

	// Second delivery succeeds and commits.
	secondBatch, err := reader.Poll(ctx, time.Second)
	if err != nil || len(secondBatch) != 1 {
		t.Fatalf("second poll (redelivery): len=%d err=%v, want len=1", len(secondBatch), err)
	}
	if outcome := state.handleRecord(ctx, secondBatch[0]); outcome != recordCommitted {
		t.Fatalf("second outcome = %v, want recordCommitted", outcome)
	}
	if attempts != 2 {
		t.Fatalf("sink attempts = %d, want 2", attempts)
	}
}

func TestRedisBusWorkerNackRequeuesAndRecovers(t *testing.T) {
	const (
		stream = "loza.worker.nack"
		group  = "loza-worker-nack-test"
	)
	mr := miniredis.RunT(t)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	bus, err := redisadapter.New(ctx, eventbus.Config{
		Type:          "redis",
		Topic:         stream,
		ConsumerGroup: group,
		Redis: eventbus.RedisConfig{
			Addr:   mr.Addr(),
			Stream: stream,
			Group:  group,
		},
	})
	if err != nil {
		t.Fatalf("new Redis bus: %v", err)
	}
	reader := newEventbusQueueReader(bus, stream, group)
	defer func() {
		if err := reader.Close(); err != nil {
			t.Errorf("close reader: %v", err)
		}
	}()
	client := goredis.NewClient(&goredis.Options{Addr: mr.Addr()})
	defer func() {
		if err := client.Close(); err != nil {
			t.Errorf("close Redis client: %v", err)
		}
	}()

	if _, err := reader.Poll(ctx, 50*time.Millisecond); err != nil {
		t.Fatalf("subscribe reader: %v", err)
	}
	if err := bus.Publish(ctx, stream, []eventbus.Envelope{{
		ID:        "worker-nack-1",
		Event:     "checkout",
		Timestamp: time.Now().UTC(),
		Body:      []byte(`{"event":"checkout"}`),
	}}); err != nil {
		t.Fatalf("publish event: %v", err)
	}

	attempts := 0
	sink := &testSink{
		writeFn: func(context.Context, []byte, *collectorevent.Event) error {
			attempts++
			if attempts == 1 {
				return errors.New("temporary sink outage")
			}
			return nil
		},
	}
	processor, err := processing.New(processing.Config{
		DeliveryPolicy:      "require_primary",
		ValidateJSONObjects: true,
	}, sink, nil, nil, nil)
	if err != nil {
		t.Fatalf("new processor: %v", err)
	}
	defer func() { _ = processor.Close() }()
	state := &workerState{processor: processor}

	firstBatch, err := reader.Poll(ctx, time.Second)
	if err != nil || len(firstBatch) != 1 {
		t.Fatalf("first poll: len=%d err=%v, want len=1", len(firstBatch), err)
	}
	if outcome := state.handleRecord(ctx, firstBatch[0]); outcome != recordNacked {
		t.Fatalf("first outcome = %v, want recordNacked", outcome)
	}

	// Redis bus requeues the failed message onto the stream for redelivery.
	secondBatch, err := reader.Poll(ctx, 2*time.Second)
	if err != nil || len(secondBatch) != 1 {
		t.Fatalf("second poll (requeued): len=%d err=%v, want len=1", len(secondBatch), err)
	}
	if outcome := state.handleRecord(ctx, secondBatch[0]); outcome != recordCommitted {
		t.Fatalf("second outcome = %v, want recordCommitted", outcome)
	}
	pending, err := client.XPending(ctx, stream, group).Result()
	if err != nil {
		t.Fatalf("pending after recovery commit: %v", err)
	}
	if pending.Count != 0 {
		t.Fatalf("pending after recovery commit = %d, want 0", pending.Count)
	}
	if attempts != 2 {
		t.Fatalf("sink attempts = %d, want 2", attempts)
	}
}

type flakySubscribeBus struct {
	mu           sync.Mutex
	attempts     int
	failAttempts int
	failErr      error
	handler      eventbus.Handler
}

func (b *flakySubscribeBus) Publish(context.Context, string, []eventbus.Envelope) error { return nil }

func (b *flakySubscribeBus) Subscribe(_ context.Context, _ string, _ string, h eventbus.Handler) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.attempts++
	if b.attempts <= b.failAttempts {
		return b.failErr
	}
	b.handler = h
	return nil
}

func (b *flakySubscribeBus) Close(context.Context) error { return nil }

func (b *flakySubscribeBus) Health(context.Context) eventbus.Health { return eventbus.Health{OK: true} }

func TestEventbusReaderRetriesAfterSubscribeFailure(t *testing.T) {
	subErr := errors.New("redis temporarily unreachable")
	bus := &flakySubscribeBus{
		failAttempts: 1,
		failErr:      subErr,
	}
	r := newEventbusQueueReader(bus, "topic", "group")
	defer func() {
		if err := r.Close(); err != nil {
			t.Errorf("close reader: %v", err)
		}
	}()

	if _, err := r.Poll(context.Background(), 10*time.Millisecond); !errors.Is(err, subErr) {
		t.Fatalf("first Poll error = %v, want %v", err, subErr)
	}

	if _, err := r.Poll(context.Background(), 10*time.Millisecond); err != nil {
		t.Fatalf("second Poll after transient subscribe failure: %v", err)
	}

	bus.mu.Lock()
	attempts := bus.attempts
	handler := bus.handler
	bus.mu.Unlock()
	if attempts != 2 {
		t.Fatalf("subscribe attempts = %d, want 2", attempts)
	}
	if handler == nil {
		t.Fatal("handler was not registered on retry")
	}
}

type blockingSubscribeBus struct {
	entered  chan struct{}
	release  chan struct{}
	mu       sync.Mutex
	subCtx   context.Context
	closeErr error
}

func (b *blockingSubscribeBus) Publish(context.Context, string, []eventbus.Envelope) error {
	return nil
}

func (b *blockingSubscribeBus) Subscribe(ctx context.Context, _ string, _ string, _ eventbus.Handler) error {
	b.mu.Lock()
	b.subCtx = ctx
	b.mu.Unlock()
	close(b.entered)
	<-b.release
	return nil
}

func (b *blockingSubscribeBus) Close(context.Context) error { return b.closeErr }

func (b *blockingSubscribeBus) Health(context.Context) eventbus.Health {
	return eventbus.Health{OK: true}
}

func TestEventbusReaderCloseDuringSubscribeCancelsContext(t *testing.T) {
	bus := &blockingSubscribeBus{
		entered: make(chan struct{}),
		release: make(chan struct{}),
	}
	r := newEventbusQueueReader(bus, "topic", "group")

	pollErr := make(chan error, 1)
	go func() {
		_, err := r.Poll(context.Background(), time.Second)
		pollErr <- err
	}()

	select {
	case <-bus.entered:
	case <-time.After(time.Second):
		t.Fatal("Poll did not enter Subscribe")
	}

	if err := r.Close(); err != nil {
		t.Fatalf("close reader during Subscribe: %v", err)
	}
	close(bus.release)

	select {
	case err := <-pollErr:
		if err == nil {
			t.Fatal("Poll error = nil, want closed error")
		}
	case <-time.After(time.Second):
		t.Fatal("Poll did not return after Subscribe released")
	}

	bus.mu.Lock()
	subCtx := bus.subCtx
	bus.mu.Unlock()
	if !errors.Is(subCtx.Err(), context.Canceled) {
		t.Fatalf("subCtx.Err() = %v, want context.Canceled", subCtx.Err())
	}
}

func TestEventbusReaderConcurrentPollAndClose(t *testing.T) {
	for i := 0; i < 50; i++ {
		bus, err := memory.New(context.Background(), eventbus.Config{})
		if err != nil {
			t.Fatalf("new memory bus: %v", err)
		}
		r := newEventbusQueueReader(bus, "events", "worker")

		var wg sync.WaitGroup
		var closeErr atomic.Pointer[error]
		start := make(chan struct{})

		for g := 0; g < 4; g++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				<-start
				_, _ = r.Poll(context.Background(), 5*time.Millisecond)
			}()
		}

		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			if err := r.Close(); err != nil {
				closeErr.Store(&err)
			}
		}()

		close(start)
		wg.Wait()

		if errPtr := closeErr.Load(); errPtr != nil {
			t.Fatalf("iteration %d: close reader: %v", i, *errPtr)
		}
		if _, err := r.Poll(context.Background(), time.Millisecond); err == nil {
			t.Fatalf("iteration %d: Poll after Close returned nil error, want closed error", i)
		}
	}
}

func TestEventbusReaderPollDrainsMultiRecordBatch(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()

	bus, err := memory.New(ctx, eventbus.Config{})
	if err != nil {
		t.Fatalf("new memory bus: %v", err)
	}
	reader := newEventbusQueueReader(bus, "events", "worker")
	defer func() {
		if err := reader.Close(); err != nil {
			t.Errorf("close reader: %v", err)
		}
	}()

	if records, err := reader.Poll(ctx, 20*time.Millisecond); err != nil {
		t.Fatalf("initial poll: %v", err)
	} else if len(records) != 0 {
		t.Fatalf("initial records = %d, want 0", len(records))
	}

	const count = 16
	envs := make([]eventbus.Envelope, count)
	for i := range envs {
		envs[i] = eventbus.Envelope{
			ID:        "evt-" + string(rune('a'+i)),
			Event:     "checkout",
			Timestamp: time.Now().UTC(),
			Body:      []byte(`{"event":"checkout"}`),
		}
	}
	if err := bus.Publish(ctx, "events", envs); err != nil {
		t.Fatalf("publish: %v", err)
	}

	// Wait briefly for the subscription goroutine to enqueue all messages into r.ch
	// without blocking on per-record settlement.
	deadline := time.Now().Add(time.Second)
	for len(reader.ch) < count && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	if got := len(reader.ch); got < 2 {
		t.Fatalf("buffered records in reader.ch = %d, want >= 2 (non-blocking explicit-ack buffering)", got)
	}

	var total int
	var maxBatch int
	for total < count {
		records, err := reader.Poll(ctx, time.Second)
		if err != nil {
			t.Fatalf("poll: %v", err)
		}
		if len(records) > maxBatch {
			maxBatch = len(records)
		}
		if err := reader.CommitBatch(ctx, records); err != nil {
			t.Fatalf("commit batch: %v", err)
		}
		total += len(records)
	}
	if maxBatch < 2 {
		t.Fatalf("max polled batch size = %d, want >= 2", maxBatch)
	}
}

func TestRedisEventbusReaderBatchPollAndCommitBatch(t *testing.T) {
	const (
		stream = "loza.worker.batch.ack"
		group  = "loza-worker-batch-ack-test"
	)
	mr := miniredis.RunT(t)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	bus, err := redisadapter.New(ctx, eventbus.Config{
		Type:          "redis",
		Topic:         stream,
		ConsumerGroup: group,
		Redis: eventbus.RedisConfig{
			Addr:              mr.Addr(),
			Stream:            stream,
			Group:             group,
			FetchCount:        8,
			PendingClaimCount: 8,
		},
	})
	if err != nil {
		t.Fatalf("new Redis bus: %v", err)
	}
	reader := newEventbusQueueReader(bus, stream, group)
	defer func() {
		if err := reader.Close(); err != nil {
			t.Errorf("close reader: %v", err)
		}
	}()
	client := goredis.NewClient(&goredis.Options{Addr: mr.Addr()})
	defer func() {
		if err := client.Close(); err != nil {
			t.Errorf("close Redis client: %v", err)
		}
	}()

	if records, err := reader.Poll(ctx, 50*time.Millisecond); err != nil {
		t.Fatalf("initial poll: %v", err)
	} else if len(records) != 0 {
		t.Fatalf("initial records = %d, want 0", len(records))
	}

	const count = 6
	envs := make([]eventbus.Envelope, count)
	for i := range envs {
		envs[i] = eventbus.Envelope{
			ID:        "redis-batch-" + string(rune('a'+i)),
			Event:     "checkout",
			Timestamp: time.Now().UTC(),
			Body:      []byte(`{"event":"checkout"}`),
		}
	}
	if err := bus.Publish(ctx, stream, envs); err != nil {
		t.Fatalf("publish: %v", err)
	}

	var received []queueRecord
	deadline := time.Now().Add(2 * time.Second)
	for len(received) < count && time.Now().Before(deadline) {
		batch, err := reader.Poll(ctx, 200*time.Millisecond)
		if err != nil {
			t.Fatalf("poll: %v", err)
		}
		received = append(received, batch...)
	}
	if len(received) != count {
		t.Fatalf("received = %d, want %d", len(received), count)
	}

	pending, err := client.XPending(ctx, stream, group).Result()
	if err != nil {
		t.Fatalf("pending before CommitBatch: %v", err)
	}
	if pending.Count != count {
		t.Fatalf("pending before CommitBatch = %d, want %d", pending.Count, count)
	}

	if err := reader.CommitBatch(ctx, received); err != nil {
		t.Fatalf("CommitBatch: %v", err)
	}

	pending, err = client.XPending(ctx, stream, group).Result()
	if err != nil {
		t.Fatalf("pending after CommitBatch: %v", err)
	}
	if pending.Count != 0 {
		t.Fatalf("pending after CommitBatch = %d, want 0", pending.Count)
	}
}

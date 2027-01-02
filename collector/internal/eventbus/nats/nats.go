// Package nats implements the NATS JetStream event bus adapter.
// This is the recommended production default for Loza.
package nats

import (
	"context"
	"encoding/json"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	"github.com/astraive/loza/collector/internal/eventbus"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
)

func init() {
	eventbus.Register("nats", New)
}

const (
	// iterErrorInitialBackoff is the delay before retrying after the first
	// iterator error. It grows exponentially up to iterErrorMaxBackoff.
	iterErrorInitialBackoff = 50 * time.Millisecond
	iterErrorMaxBackoff     = 2 * time.Second

	// defaultNATSPullMaxMessages is the default JetStream pull batch size when
	// NATSConfig.PullMaxMessages is unset.
	defaultNATSPullMaxMessages = 100
)

// messageIterator is the subset of jetstream.MessagesContext used by the
// consume loop. Keeping it narrow lets the loop be unit-tested without a
// running NATS server.
type messageIterator interface {
	Next(opts ...jetstream.NextOpt) (jetstream.Msg, error)
}

// stoppableIterator is a messageIterator that also supports Stop. The iterator
// returned by consumer.Messages implements it; the bus records Stop as a
// shutdown hook so Close can invalidate a pending iterator.
type stoppableIterator interface {
	messageIterator
	Stop()
}
type onceStoppableIterator struct {
	stoppableIterator
	once sync.Once
}

func (i *onceStoppableIterator) Stop() {
	i.once.Do(i.stoppableIterator.Stop)
}

// sleepFunc waits for d or until ctx is done. It reports whether the wait
// completed; false tells the caller to stop consuming.
type sleepFunc func(ctx context.Context, d time.Duration) bool

func sleepWithContext(ctx context.Context, d time.Duration) bool {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-t.C:
		return true
	case <-ctx.Done():
		return false
	}
}

type natsBus struct {
	conn   *nats.Conn
	js     jetstream.JetStream
	cfg    eventbus.NATSConfig
	dlqCfg string
	closed atomic.Bool
	mu     sync.Mutex
	// ctx is the bus lifecycle context. It cancels each subscription while
	// subscriptions still derive their values and deadlines from their callers.
	ctx    context.Context
	subs   []subscription
	cancel context.CancelFunc
}

// subscription holds the shutdown hooks for one Subscribe call. cancel stops
// the consumer context, stop invalidates the iterator, and stopBus releases
// the hook connecting the subscription to the bus lifecycle.
type subscription struct {
	cancel  context.CancelFunc
	stop    func()
	stopBus func() bool
	done    chan struct{}
	cleanup func()
}

// New creates a new NATS JetStream event bus.
func New(ctx context.Context, cfg eventbus.Config) (eventbus.Bus, error) {
	nc := cfg.NATS
	if nc.URL == "" {
		nc.URL = nats.DefaultURL
	}
	if nc.Stream == "" {
		nc.Stream = "LOZA"
	}
	if nc.Subject == "" {
		nc.Subject = cfg.Topic
	}
	if nc.Subject == "" {
		nc.Subject = "loza.events.raw"
	}
	if nc.Durable == "" {
		nc.Durable = cfg.ConsumerGroup
	}
	if nc.Durable == "" {
		nc.Durable = "loza-worker"
	}

	opts := []nats.Option{nats.Name("loza-collector")}
	if nc.Username != "" && nc.Password != "" {
		opts = append(opts, nats.UserInfo(nc.Username, nc.Password))
	}

	conn, err := nats.Connect(nc.URL, opts...)
	if err != nil {
		return nil, fmt.Errorf("eventbus/nats: connect: %w", err)
	}

	js, err := jetstream.New(conn)
	if err != nil {
		conn.Close()
		return nil, fmt.Errorf("eventbus/nats: jetstream: %w", err)
	}

	// Ensure stream exists
	subjects := []string{nc.Subject}
	if cfg.DLQTopic != "" {
		subjects = append(subjects, cfg.DLQTopic)
	}
	_, err = js.CreateOrUpdateStream(ctx, jetstream.StreamConfig{
		Name:      nc.Stream,
		Subjects:  subjects,
		Retention: jetstream.WorkQueuePolicy,
		Storage:   jetstream.FileStorage,
		MaxAge:    7 * 24 * time.Hour, // 7 days retention
	})
	if err != nil {
		conn.Close()
		return nil, fmt.Errorf("eventbus/nats: create stream: %w", err)
	}

	busCtx, cancel := context.WithCancel(context.Background())

	return &natsBus{
		conn:   conn,
		js:     js,
		cfg:    nc,
		dlqCfg: cfg.DLQTopic,
		ctx:    busCtx,
		cancel: cancel,
	}, nil
}

func (b *natsBus) Publish(ctx context.Context, topic string, events []eventbus.Envelope) error {
	if b.closed.Load() {
		return eventbus.ErrBusClosed
	}
	if len(events) == 0 {
		return nil
	}

	subject := topic
	if subject == "" {
		subject = b.cfg.Subject
	}

	payloads := make([][]byte, len(events))
	for i, env := range events {
		data, err := json.Marshal(env)
		if err != nil {
			return fmt.Errorf("eventbus/nats: marshal envelope: %w", err)
		}
		payloads[i] = data
	}

	futures := make([]jetstream.PubAckFuture, 0, len(payloads))
	for _, data := range payloads {
		if err := ctx.Err(); err != nil {
			return fmt.Errorf("eventbus/nats: publish: %w", err)
		}
		future, err := b.js.PublishAsync(subject, data)
		if err != nil {
			return fmt.Errorf("eventbus/nats: publish: %w", err)
		}
		futures = append(futures, future)
	}

	var firstErr error
	for _, future := range futures {
		select {
		case <-future.Ok():
		case err := <-future.Err():
			if firstErr == nil {
				firstErr = fmt.Errorf("eventbus/nats: publish: %w", err)
			}
		case <-ctx.Done():
			return fmt.Errorf("eventbus/nats: publish: %w", ctx.Err())
		}
	}
	return firstErr
}

func (b *natsBus) pullMaxMessages() int {
	if b.cfg.PullMaxMessages > 0 {
		return b.cfg.PullMaxMessages
	}
	return defaultNATSPullMaxMessages
}

// SubscribeExplicitAck implements eventbus.ExplicitAckSubscriber. The NATS
// adapter already leaves acknowledgment exclusively to Message.Ack/Nack.
func (b *natsBus) SubscribeExplicitAck(ctx context.Context, topic string, group string, handler eventbus.Handler) error {
	return b.Subscribe(ctx, topic, group, handler)
}

func (b *natsBus) Subscribe(ctx context.Context, topic string, group string, handler eventbus.Handler) error {
	if b.closed.Load() {
		return eventbus.ErrBusClosed
	}

	subject := topic
	if subject == "" {
		subject = b.cfg.Subject
	}
	durable := group
	if durable == "" {
		durable = b.cfg.Durable
	}

	// A subscription ends when either its caller or the whole bus closes.
	// Preserve the caller's values and deadline while also tying the
	// subscription lifetime to the bus.
	subCtx, cancel := context.WithCancel(ctx)
	consumer, err := b.js.CreateOrUpdateConsumer(ctx, b.cfg.Stream, jetstream.ConsumerConfig{
		Durable:       durable,
		FilterSubject: subject,
		AckPolicy:     jetstream.AckExplicitPolicy,
		MaxDeliver:    5,
		AckWait:       30 * time.Second,
	})
	if err != nil {
		cancel()
		return fmt.Errorf("eventbus/nats: create consumer: %w", err)
	}

	iter, err := consumer.Messages(jetstream.PullMaxMessages(b.pullMaxMessages()))
	if err != nil {
		cancel()
		return fmt.Errorf("eventbus/nats: messages: %w", err)
	}
	stoppingIter := &onceStoppableIterator{stoppableIterator: iter}
	done := make(chan struct{})
	var cleanupOnce sync.Once
	var watchesMu sync.Mutex
	var stopCaller func() bool
	var stopBus func() bool
	cleanup := func() {
		cleanupOnce.Do(func() {
			watchesMu.Lock()
			stopCallerWatch, stopBusWatch := stopCaller, stopBus
			watchesMu.Unlock()
			if stopCallerWatch != nil {
				stopCallerWatch()
			}
			if stopBusWatch != nil {
				stopBusWatch()
			}
			cancel()
			stoppingIter.Stop()
			b.removeSubscription(done)
		})
	}
	b.mu.Lock()
	if b.closed.Load() {
		b.mu.Unlock()
		cancel()
		stoppingIter.Stop()
		return eventbus.ErrBusClosed
	}
	sub := subscription{cancel: cancel, stop: stoppingIter.Stop, done: done, cleanup: cleanup}
	b.subs = append(b.subs, sub)
	watchesMu.Lock()
	stopCaller = context.AfterFunc(ctx, cleanup)
	stopBus = context.AfterFunc(b.ctx, cleanup)
	watchesMu.Unlock()
	b.subs[len(b.subs)-1].stopBus = stopBus
	b.mu.Unlock()

	go func() {
		defer close(done)
		defer b.removeSubscription(done)
		defer cleanup()
		b.consume(subCtx, stoppingIter, subject, handler)
	}()

	return nil
}

func (b *natsBus) removeSubscription(done chan struct{}) {
	b.mu.Lock()
	defer b.mu.Unlock()
	for i := range b.subs {
		if b.subs[i].done != done {
			continue
		}
		copy(b.subs[i:], b.subs[i+1:])
		b.subs = b.subs[:len(b.subs)-1]
		return
	}
}

// consumeMessages drains iter and dispatches messages to handler. An error
// from iter.Next() can be persistent (e.g. a deleted consumer or a lost
// connection) and would otherwise make the loop spin with no delay. Apply an
// exponential backoff, capped at maxBackoff, before retrying. A successful
// message resets the backoff.
//
// NextContext is used so a blocked iter.Next returns promptly when ctx is
// cancelled; combined with the closed flag this gives clean shutdown (the
// subscription lifecycle wired up by Subscribe/Close).
func consumeMessages(ctx context.Context, closed *atomic.Bool, iter messageIterator, subject string, handler eventbus.Handler, sleep sleepFunc, initialBackoff, maxBackoff time.Duration) {
	backoff := initialBackoff
	for {
		msg, err := iter.Next(jetstream.NextContext(ctx))
		if err != nil {
			if closed.Load() || ctx.Err() != nil {
				return
			}
			if !sleep(ctx, backoff) || closed.Load() {
				return
			}
			if backoff < maxBackoff {
				backoff *= 2
				if backoff > maxBackoff {
					backoff = maxBackoff
				}
			}
			continue
		}
		backoff = initialBackoff

		handleMessage(ctx, msg, subject, handler)
	}
}

// handleMessage delivers one JetStream message to the handler.
//
// Acknowledgment is owned exclusively by the handler through Message.Ack and
// Message.Nack. The handler's return value is deliberately not used to ack or
// nack the message: a handler may defer Ack until a downstream commit, may call
// Nack and still return nil, or may call Ack and still return an error. Using
// the return value here produced double acknowledgments and acked messages the
// handler had nacked.
func handleMessage(ctx context.Context, msg jetstream.Msg, subject string, handler eventbus.Handler) {
	var env eventbus.Envelope
	if err := json.Unmarshal(msg.Data(), &env); err != nil {
		// A malformed envelope never reaches the handler, so the adapter nacks it.
		_ = msg.Nak()
		return
	}

	busMsg := &natsMessage{
		id:    env.ID,
		topic: subject,
		env:   env,
		msg:   msg,
	}
	// Informational only: never convert the return value into an adapter ack.
	_ = handler(ctx, busMsg)
}

// consume is the bus-owned consume loop. It wires the subscription lifecycle
// (the bus closed flag and context cancellation) into consumeMessages, using
// the standard capped iterator backoff settings.
func (b *natsBus) consume(ctx context.Context, iter stoppableIterator, subject string, handler eventbus.Handler) {
	defer iter.Stop()
	consumeMessages(ctx, &b.closed, iter, subject, handler, sleepWithContext,
		iterErrorInitialBackoff, iterErrorMaxBackoff)
}

func (b *natsBus) Close(_ context.Context) error {
	if !b.closed.CompareAndSwap(false, true) {
		return nil
	}
	b.mu.Lock()
	subs := b.subs
	b.subs = nil
	b.mu.Unlock()
	for _, sub := range subs {
		if sub.cleanup != nil {
			sub.cleanup()
			continue
		}
		if sub.stopBus != nil {
			sub.stopBus()
		}
		if sub.cancel != nil {
			sub.cancel()
		}
		if sub.stop != nil {
			sub.stop()
		}
	}
	if b.cancel != nil {
		b.cancel()
	}
	if b.conn != nil {
		b.conn.Close()
	}
	return nil
}

func (b *natsBus) Health(_ context.Context) eventbus.Health {
	if b.closed.Load() {
		return eventbus.Health{OK: false, Detail: "closed"}
	}
	if !b.conn.IsConnected() {
		return eventbus.Health{OK: false, Detail: "disconnected"}
	}
	return eventbus.Health{OK: true}
}

func (b *natsBus) PublishDLQ(ctx context.Context, original eventbus.Envelope, reason error) error {
	dlqTopic := b.dlqCfg
	if dlqTopic == "" {
		dlqTopic = "loza.events.dlq"
	}
	if original.Headers == nil {
		original.Headers = make(map[string]string)
	}
	original.Headers["dlq_reason"] = eventbus.DLQReasonString(reason)
	if reason != nil {
		original.Headers["dlq_reason"] = reason.Error()
	}
	original.Headers["dlq_time"] = time.Now().UTC().Format(time.RFC3339Nano)
	return b.Publish(ctx, dlqTopic, []eventbus.Envelope{original})
}

type natsMessage struct {
	id    string
	topic string
	env   eventbus.Envelope
	msg   jetstream.Msg
}

func (m *natsMessage) ID() string                            { return m.id }
func (m *natsMessage) Topic() string                         { return m.topic }
func (m *natsMessage) Envelope() eventbus.Envelope           { return m.env }
func (m *natsMessage) Ack(_ context.Context) error           { return m.msg.Ack() }
func (m *natsMessage) Nack(_ context.Context, _ error) error { return m.msg.Nak() }

var _ eventbus.Bus = (*natsBus)(nil)
var _ eventbus.DeadLetterPublisher = (*natsBus)(nil)
var _ eventbus.ExplicitAckSubscriber = (*natsBus)(nil)

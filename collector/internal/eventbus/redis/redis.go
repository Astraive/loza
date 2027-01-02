// Package redis implements the Redis Streams event bus adapter.
// Good for simple self-hosted deployments with Docker Compose.
package redis

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/astraive/loza/collector/internal/eventbus"
	"github.com/redis/go-redis/v9"
	"github.com/rs/zerolog/log"
)

func init() {
	eventbus.Register("redis", New)
}

// maxRedisDeliveryAttempts is the number of times a message whose handler keeps
// failing is redelivered before it is moved to the dead-letter stream.
const maxRedisDeliveryAttempts = 3

const redisNackTimeout = 2 * time.Second

const redisReadBlock = time.Second

// Pending entries are reclaimed only after this idle period. Active handlers
// refresh their pending-entry claim before the threshold expires.
const redisPendingClaimIdle = 30 * time.Second

const redisPendingClaimInterval = 5 * time.Second

const redisClaimHeartbeatInterval = 10 * time.Second

// Claim abandoned entries in configurable batches (default 1 for backward compatibility).
const defaultRedisPendingClaimCount int64 = 1

// Fetch count default for direct redis.New callers when FetchCount is unset.
const defaultRedisFetchCount int64 = 1

// redisPublishPipelineChunkSize bounds the number of XAdd commands sent in a
// single Redis pipeline round-trip.
const redisPublishPipelineChunkSize = 256

var errNackWithoutCause = errors.New("eventbus/redis: message nacked without cause")

type redisBus struct {
	client                 *redis.Client
	cfg                    eventbus.RedisConfig
	dlqCfg                 string
	closed                 atomic.Bool
	closing                atomic.Bool
	mu                     sync.Mutex
	subs                   []context.CancelFunc
	subsWg                 sync.WaitGroup
	pendingClaimIdle       time.Duration
	pendingClaimInterval   time.Duration
	claimHeartbeatInterval time.Duration
}

// New creates a new Redis Streams event bus.
func New(_ context.Context, cfg eventbus.Config) (eventbus.Bus, error) {
	rc := cfg.Redis
	if rc.Addr == "" {
		rc.Addr = "127.0.0.1:6379"
	}
	if rc.Stream == "" {
		rc.Stream = cfg.Topic
	}
	if rc.Stream == "" {
		rc.Stream = "loza.events.raw"
	}
	if rc.Group == "" {
		rc.Group = cfg.ConsumerGroup
	}
	if rc.Group == "" {
		rc.Group = "loza-worker"
	}

	client := redis.NewClient(&redis.Options{
		Addr:     rc.Addr,
		Password: rc.Password,
		DB:       rc.DB,
	})

	// Verify connection
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := client.Ping(ctx).Err(); err != nil {
		client.Close()
		return nil, fmt.Errorf("eventbus/redis: ping: %w", err)
	}

	// Ensure consumer group exists
	err := client.XGroupCreateMkStream(ctx, rc.Stream, rc.Group, "0").Err()
	if err != nil && !isBusyGroupErr(err) {
		client.Close()
		return nil, fmt.Errorf("eventbus/redis: create group: %w", err)
	}

	return &redisBus{
		client:                 client,
		cfg:                    rc,
		dlqCfg:                 cfg.DLQTopic,
		pendingClaimIdle:       redisPendingClaimIdle,
		pendingClaimInterval:   redisPendingClaimInterval,
		claimHeartbeatInterval: redisClaimHeartbeatInterval,
	}, nil
}

func (b *redisBus) Publish(ctx context.Context, topic string, events []eventbus.Envelope) error {
	if b.closed.Load() || b.closing.Load() {
		return eventbus.ErrBusClosed
	}
	return b.publish(ctx, topic, events)
}

func (b *redisBus) fetchCount() int64 {
	if b.cfg.FetchCount > 0 {
		return b.cfg.FetchCount
	}
	return defaultRedisFetchCount
}

func (b *redisBus) pendingClaimCount() int64 {
	if b.cfg.PendingClaimCount > 0 {
		return b.cfg.PendingClaimCount
	}
	return defaultRedisPendingClaimCount
}

func (b *redisBus) publish(ctx context.Context, topic string, events []eventbus.Envelope) error {
	if b.closed.Load() || b.closing.Load() {
		return eventbus.ErrBusClosed
	}
	if len(events) == 0 {
		return nil
	}

	stream := topic
	if stream == "" {
		stream = b.cfg.Stream
	}

	maxLen := b.cfg.MaxLen
	if maxLen <= 0 {
		maxLen = 1000000
	}

	payloads := make([][]byte, len(events))
	for i, env := range events {
		data, err := json.Marshal(env)
		if err != nil {
			return fmt.Errorf("eventbus/redis: marshal: %w", err)
		}
		payloads[i] = data
	}

	for start := 0; start < len(payloads); start += redisPublishPipelineChunkSize {
		end := start + redisPublishPipelineChunkSize
		if end > len(payloads) {
			end = len(payloads)
		}
		pipe := b.client.Pipeline()
		cmds := make([]*redis.StringCmd, 0, end-start)
		for _, data := range payloads[start:end] {
			args := &redis.XAddArgs{
				Stream: stream,
				MaxLen: maxLen,
				Approx: true,
				Values: map[string]any{"body": data},
			}
			cmds = append(cmds, pipe.XAdd(ctx, args))
		}
		if _, err := pipe.Exec(ctx); err != nil {
			return fmt.Errorf("eventbus/redis: xadd: %w", err)
		}
		for _, cmd := range cmds {
			if err := cmd.Err(); err != nil {
				return fmt.Errorf("eventbus/redis: xadd: %w", err)
			}
		}
	}
	return nil
}

func (b *redisBus) Subscribe(ctx context.Context, topic string, group string, handler eventbus.Handler) error {
	return b.subscribe(ctx, topic, group, handler, false)
}

// SubscribeExplicitAck implements eventbus.ExplicitAckSubscriber. Messages are
// tracked by the subscription's shared lease-renewal loop until settled via
// Message.Ack, AckBatch, or Message.Nack, and returning nil from handler does
// not auto-acknowledge the message.
func (b *redisBus) SubscribeExplicitAck(ctx context.Context, topic string, group string, handler eventbus.Handler) error {
	return b.subscribe(ctx, topic, group, handler, true)
}

func (b *redisBus) subscribe(ctx context.Context, topic string, group string, handler eventbus.Handler, explicitAck bool) error {
	if b.closed.Load() || b.closing.Load() {
		return eventbus.ErrBusClosed
	}

	stream := topic
	if stream == "" {
		stream = b.cfg.Stream
	}
	consumerGroup := group
	if consumerGroup == "" {
		consumerGroup = b.cfg.Group
	}

	consumerName := fmt.Sprintf("consumer-%d", time.Now().UnixNano())

	// Create consumer group if it doesn't exist (MkStream creates the stream too)
	if err := b.client.XGroupCreateMkStream(ctx, stream, consumerGroup, "0").Err(); err != nil {
		// BUSYGROUP means the group already exists, which is fine
		if !isBusyGroupErr(err) {
			return fmt.Errorf("eventbus/redis: create group: %w", err)
		}
	}

	subCtx, cancel := context.WithCancel(ctx)
	b.mu.Lock()
	if b.closed.Load() || b.closing.Load() {
		b.mu.Unlock()
		cancel()
		return eventbus.ErrBusClosed
	}
	b.subs = append(b.subs, cancel)
	b.subsWg.Add(1)
	b.mu.Unlock()

	go func() {
		defer b.subsWg.Done()
		b.consume(subCtx, stream, consumerGroup, consumerName, handler, explicitAck)
	}()
	return nil
}

func isBusyGroupErr(err error) bool {
	if err == nil {
		return false
	}
	// go-redis reports server replies as redis.Error; HasErrorPrefix looks
	// through wrapping (and an optional "ERR " prefix). Fall back to the
	// rendered message so driver/version differences don't make startup fail
	// spuriously when the group already exists.
	return redis.HasErrorPrefix(err, "BUSYGROUP") || strings.HasPrefix(err.Error(), "BUSYGROUP")
}

func (b *redisBus) consume(ctx context.Context, stream, group, consumer string, handler eventbus.Handler, explicitAck bool) {
	tracker := newLeaseTracker()
	renewCtx, cancelRenew := context.WithCancel(ctx)
	renewDone := make(chan struct{})
	go func() {
		defer close(renewDone)
		b.runLeaseRenewalLoop(renewCtx, stream, group, consumer, tracker)
	}()
	defer func() {
		cancelRenew()
		<-renewDone
	}()

	var nextPendingClaim time.Time
	fetchCount := b.fetchCount()
	for {
		if ctx.Err() != nil {
			return
		}
		if nextPendingClaim.IsZero() || !time.Now().Before(nextPendingClaim) {
			if !b.claimPending(ctx, stream, group, consumer, handler, explicitAck, tracker) {
				return
			}
			nextPendingClaim = time.Now().Add(b.pendingClaimInterval)
		}

		streams, err := b.client.XReadGroup(ctx, &redis.XReadGroupArgs{
			Group:    group,
			Consumer: consumer,
			Streams:  []string{stream, ">"},
			Count:    fetchCount,
			Block:    redisReadBlock,
		}).Result()
		if err != nil {
			if ctx.Err() != nil {
				return
			}
			if err == redis.Nil {
				continue
			}
			time.Sleep(time.Second)
			continue
		}

		for _, s := range streams {
			for _, msg := range s.Messages {
				if !b.handleMessage(ctx, stream, group, msg, handler, explicitAck, tracker) {
					return
				}
			}
		}
	}
}

func (b *redisBus) claimPending(
	ctx context.Context,
	stream, group, consumer string,
	handler eventbus.Handler,
	explicitAck bool,
	tracker *leaseTracker,
) bool {
	pending, err := b.client.XPendingExt(ctx, &redis.XPendingExtArgs{
		Stream: stream,
		Group:  group,
		Idle:   b.pendingClaimIdle,
		Start:  "-",
		End:    "+",
		Count:  b.pendingClaimCount(),
	}).Result()
	if err != nil {
		if ctx.Err() == nil {
			log.Error().Err(err).Str("stream", stream).Str("group", group).
				Msg("failed to inspect Redis pending entries")
		}
		return ctx.Err() == nil
	}
	if len(pending) == 0 {
		return true
	}

	ids := make([]string, 0, len(pending))
	for _, entry := range pending {
		ids = append(ids, entry.ID)
	}
	messages, err := b.client.XClaim(ctx, &redis.XClaimArgs{
		Stream:   stream,
		Group:    group,
		Consumer: consumer,
		MinIdle:  b.pendingClaimIdle,
		Messages: ids,
	}).Result()
	if err != nil {
		if ctx.Err() == nil {
			log.Error().Err(err).Str("stream", stream).Str("group", group).
				Msg("failed to claim stale Redis pending entries")
		}
		return ctx.Err() == nil
	}
	for _, msg := range messages {
		if !b.handleMessage(ctx, stream, group, msg, handler, explicitAck, tracker) {
			return false
		}
	}
	return true
}

func (b *redisBus) handleMessage(
	ctx context.Context,
	stream, group string,
	msg redis.XMessage,
	handler eventbus.Handler,
	explicitAck bool,
	tracker *leaseTracker,
) bool {
	if b.closing.Load() || ctx.Err() != nil {
		return false
	}
	env, ok := decodeMessage(msg)
	if !ok {
		ackCtx, ackCancel := context.WithTimeout(context.WithoutCancel(ctx), redisNackTimeout)
		err := b.client.XAck(ackCtx, stream, group, msg.ID).Err()
		ackCancel()
		if err != nil {
			log.Error().Err(err).Str("stream", stream).Str("message_id", msg.ID).
				Msg("failed to acknowledge malformed Redis message")
		}
		return ctx.Err() == nil
	}

	busMsg := &redisMessage{
		id:       env.ID,
		topic:    stream,
		env:      env,
		client:   b.client,
		stream:   stream,
		group:    group,
		streamID: msg.ID,
		bus:      b,
		tracker:  tracker,
	}

	if explicitAck {
		tracker.add(msg.ID, nil)
		if err := handler(ctx, busMsg); err != nil {
			tracker.remove(msg.ID)
			if b.closing.Load() || ctx.Err() != nil {
				return false
			}
		}
		return !b.closing.Load() && ctx.Err() == nil
	}

	handlerCtx, cancelHandler := context.WithCancel(ctx)
	defer cancelHandler()
	var leaseLost atomic.Bool
	tracker.add(msg.ID, func() {
		leaseLost.Store(true)
		cancelHandler()
	})
	handlerErr := func() error {
		defer tracker.remove(msg.ID)
		return handler(handlerCtx, busMsg)
	}()
	if leaseLost.Load() {
		return !b.closing.Load() && ctx.Err() == nil
	}
	if handlerErr != nil {
		// An interrupted handler was not committed. Leave it pending so a later
		// consumer can claim it without spending the retry budget.
		if b.closing.Load() || ctx.Err() != nil {
			return false
		}
		nackCtx, nackCancel := context.WithTimeout(context.WithoutCancel(ctx), redisNackTimeout)
		err := busMsg.Nack(nackCtx, handlerErr)
		nackCancel()
		if err != nil {
			log.Error().Err(err).Str("stream", stream).Str("message_id", msg.ID).
				Msg("failed to release Redis message; it remains pending for recovery")
		}
		return !b.closing.Load() && ctx.Err() == nil
	}
	if b.closing.Load() || ctx.Err() != nil {
		return false
	}
	if err := busMsg.Ack(ctx); err != nil {
		log.Error().Err(err).Str("stream", stream).Str("message_id", msg.ID).
			Msg("failed to acknowledge Redis message; it remains pending for recovery")
	}
	return !b.closing.Load() && ctx.Err() == nil
}

// leaseTracker tracks active in-flight stream IDs for a subscription so a
// single shared lease-renewal goroutine can refresh all active leases in one
// batched XClaimJustID call.
type leaseTracker struct {
	mu     sync.Mutex
	active map[string]func()
}

func newLeaseTracker() *leaseTracker {
	return &leaseTracker{
		active: make(map[string]func()),
	}
}

func (t *leaseTracker) add(streamID string, onLost func()) {
	t.mu.Lock()
	t.active[streamID] = onLost
	t.mu.Unlock()
}

func (t *leaseTracker) remove(streamID string) {
	t.mu.Lock()
	delete(t.active, streamID)
	t.mu.Unlock()
}

func (t *leaseTracker) removeMany(streamIDs []string) {
	t.mu.Lock()
	for _, id := range streamIDs {
		delete(t.active, id)
	}
	t.mu.Unlock()
}

func (t *leaseTracker) snapshot() []string {
	t.mu.Lock()
	defer t.mu.Unlock()
	if len(t.active) == 0 {
		return nil
	}
	ids := make([]string, 0, len(t.active))
	for id := range t.active {
		ids = append(ids, id)
	}
	return ids
}

func (t *leaseTracker) failAll() {
	t.mu.Lock()
	callbacks := make([]func(), 0, len(t.active))
	for id, cb := range t.active {
		if cb != nil {
			callbacks = append(callbacks, cb)
		}
		delete(t.active, id)
	}
	t.mu.Unlock()
	for _, cb := range callbacks {
		cb()
	}
}

// runLeaseRenewalLoop refreshes all active pending-entry idle times for a
// subscription in a single batched XClaimJustID call per tick. JUSTID avoids
// incrementing Redis's delivery count for lease renewals.
func (b *redisBus) runLeaseRenewalLoop(
	ctx context.Context,
	stream, group, consumer string,
	tracker *leaseTracker,
) {
	interval := b.claimHeartbeatInterval
	if interval <= 0 {
		interval = redisClaimHeartbeatInterval
	}
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			ids := tracker.snapshot()
			if len(ids) == 0 {
				continue
			}
			renewCtx, renewCancel := context.WithTimeout(ctx, redisNackTimeout)
			_, err := b.client.XClaimJustID(renewCtx, &redis.XClaimArgs{
				Stream:   stream,
				Group:    group,
				Consumer: consumer,
				MinIdle:  0,
				Messages: ids,
			}).Result()
			renewCancel()
			if err != nil && ctx.Err() == nil {
				log.Error().Err(err).Str("stream", stream).Str("group", group).
					Str("consumer", consumer).Int("message_count", len(ids)).
					Msg("failed to refresh active Redis message claims; canceling handlers")
				tracker.failAll()
			}
		}
	}
}

// decodeMessage extracts the envelope from a Redis stream entry.
func decodeMessage(msg redis.XMessage) (eventbus.Envelope, bool) {
	bodyRaw, ok := msg.Values["body"]
	if !ok {
		return eventbus.Envelope{}, false
	}
	body, ok := bodyRaw.(string)
	if !ok {
		return eventbus.Envelope{}, false
	}
	var env eventbus.Envelope
	if err := json.Unmarshal([]byte(body), &env); err != nil {
		return eventbus.Envelope{}, false
	}
	return env, true
}

// failMessage releases a message whose handler failed. It re-publishes the
// message to the stream for a bounded number of retry attempts and routes it
// to the DLQ once the retry budget is exhausted. The original pending entry is
// always acknowledged so the consumer group's pending list does not grow.
func (b *redisBus) failMessage(ctx context.Context, stream, group, streamID string, env eventbus.Envelope, cause error) error {
	if b.closed.Load() || b.closing.Load() {
		return eventbus.ErrBusClosed
	}
	if cause == nil {
		cause = errNackWithoutCause
	}
	env.Attempts++
	if env.Attempts >= maxRedisDeliveryAttempts {
		if dlqErr := b.publishDLQ(ctx, env, cause); dlqErr == nil {
			return b.client.XAck(ctx, stream, group, streamID).Err()
		} else if errors.Is(dlqErr, eventbus.ErrBusClosed) {
			return eventbus.ErrBusClosed
		}
		// If the DLQ is unavailable, requeue instead of losing the message.
	}
	if pubErr := b.publish(ctx, stream, []eventbus.Envelope{env}); pubErr != nil {
		return pubErr
	}
	return b.client.XAck(ctx, stream, group, streamID).Err()
}

func (b *redisBus) Close(ctx context.Context) error {
	b.mu.Lock()
	if b.closing.Load() {
		b.mu.Unlock()
		return nil
	}
	b.closing.Store(true)
	for _, cancel := range b.subs {
		cancel()
	}
	b.subs = nil
	b.mu.Unlock()

	done := make(chan struct{})
	go func() {
		b.subsWg.Wait()
		close(done)
	}()
	var waitErr error
	select {
	case <-done:
	case <-ctx.Done():
		waitErr = ctx.Err()
	}
	b.closed.Store(true)
	return errors.Join(waitErr, b.client.Close())
}

func (b *redisBus) Health(ctx context.Context) eventbus.Health {
	if b.closed.Load() || b.closing.Load() {
		return eventbus.Health{OK: false, Detail: "closed"}
	}
	if err := b.client.Ping(ctx).Err(); err != nil {
		return eventbus.Health{OK: false, Detail: err.Error()}
	}
	return eventbus.Health{OK: true}
}

func (b *redisBus) PublishDLQ(ctx context.Context, original eventbus.Envelope, reason error) error {
	if b.closed.Load() || b.closing.Load() {
		return eventbus.ErrBusClosed
	}
	return b.publishDLQ(ctx, original, reason)
}

func (b *redisBus) publishDLQ(ctx context.Context, original eventbus.Envelope, reason error) error {
	dlqTopic := b.dlqCfg
	if dlqTopic == "" {
		dlqTopic = "loza.events.dlq"
	}
	if original.Headers == nil {
		original.Headers = make(map[string]string)
	}
	original.Headers["dlq_reason"] = eventbus.DLQReasonString(reason)
	original.Headers["dlq_time"] = time.Now().UTC().Format(time.RFC3339Nano)
	return b.publish(ctx, dlqTopic, []eventbus.Envelope{original})
}

// AckBatch implements eventbus.BatchAcker by acknowledging all unsettled Redis
// messages in one variadic XAck call per (stream, group).
func (b *redisBus) AckBatch(ctx context.Context, msgs []eventbus.Message) error {
	if len(msgs) == 0 {
		return nil
	}
	type streamGroupKey struct {
		stream string
		group  string
	}
	type groupedBatch struct {
		ids      []string
		trackers map[*leaseTracker][]string
	}
	grouped := make(map[streamGroupKey]*groupedBatch)
	var order []streamGroupKey
	var firstErr error

	for _, msg := range msgs {
		rm, ok := msg.(*redisMessage)
		if !ok {
			if err := msg.Ack(ctx); err != nil && firstErr == nil {
				firstErr = err
			}
			continue
		}
		if !rm.settled.CompareAndSwap(false, true) {
			continue
		}
		key := streamGroupKey{stream: rm.stream, group: rm.group}
		gb, exists := grouped[key]
		if !exists {
			gb = &groupedBatch{trackers: make(map[*leaseTracker][]string)}
			grouped[key] = gb
			order = append(order, key)
		}
		gb.ids = append(gb.ids, rm.streamID)
		if rm.tracker != nil {
			gb.trackers[rm.tracker] = append(gb.trackers[rm.tracker], rm.streamID)
		}
	}

	for _, key := range order {
		gb := grouped[key]
		if err := b.client.XAck(ctx, key.stream, key.group, gb.ids...).Err(); err != nil && firstErr == nil {
			firstErr = err
		}
		for tracker, ids := range gb.trackers {
			tracker.removeMany(ids)
		}
	}
	return firstErr
}

type redisMessage struct {
	id       string
	topic    string
	env      eventbus.Envelope
	client   *redis.Client
	stream   string
	group    string
	streamID string
	bus      *redisBus
	tracker  *leaseTracker
	settled  atomic.Bool
}

func (m *redisMessage) ID() string                  { return m.id }
func (m *redisMessage) Topic() string               { return m.topic }
func (m *redisMessage) Envelope() eventbus.Envelope { return m.env }

// Ack acknowledges the pending entry so it is not redelivered.
func (m *redisMessage) Ack(ctx context.Context) error {
	if !m.settled.CompareAndSwap(false, true) {
		return nil
	}
	err := m.client.XAck(ctx, m.stream, m.group, m.streamID).Err()
	if m.tracker != nil {
		m.tracker.remove(m.streamID)
	}
	return err
}

// Nack releases the pending entry: the message is requeued for another
// delivery attempt and, once the retry budget is exhausted, moved to the DLQ.
func (m *redisMessage) Nack(ctx context.Context, cause error) error {
	if !m.settled.CompareAndSwap(false, true) {
		return nil
	}
	defer func() {
		if m.tracker != nil {
			m.tracker.remove(m.streamID)
		}
	}()
	if m.bus == nil {
		return m.client.XAck(ctx, m.stream, m.group, m.streamID).Err()
	}
	return m.bus.failMessage(ctx, m.stream, m.group, m.streamID, m.env, cause)
}

var _ eventbus.Bus = (*redisBus)(nil)
var _ eventbus.DeadLetterPublisher = (*redisBus)(nil)
var _ eventbus.ExplicitAckSubscriber = (*redisBus)(nil)
var _ eventbus.BatchAcker = (*redisBus)(nil)

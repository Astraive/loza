// Package kafka implements the Kafka event bus adapter.
// This is the enterprise-grade adapter for high-throughput, long-retention deployments.
package kafka

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	"github.com/astraive/loza/collector/internal/eventbus"
	"github.com/rs/zerolog/log"
	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
)

func init() {
	eventbus.Register("kafka", New)
}

const (
	// consumeErrorInitialBackoff is the delay before retrying after a fetch,
	// DLQ, or commit error. It grows exponentially up to consumeErrorMaxBackoff.
	consumeErrorInitialBackoff = 50 * time.Millisecond
	consumeErrorMaxBackoff     = 2 * time.Second

	// dlqPublishTimeout bounds in-flight DLQ publication and post-DLQ offset
	// commits so shutdown can drain cleanly without hanging indefinitely.
	dlqPublishTimeout = 5 * time.Second

	// subscribeReadyTimeout is how long Subscribe waits for consumer group
	// partition assignment before timing out.
	subscribeReadyTimeout = 30 * time.Second
)

var errNackWithoutCause = errors.New("eventbus/kafka: message nacked without cause")

// kafkaConsumer is the narrow subset of *kgo.Client used by the consumer loop
// and message settlement. Keeping it narrow enables brokerless unit tests.
type kafkaConsumer interface {
	PollFetches(ctx context.Context) kgo.Fetches
	CommitRecords(ctx context.Context, rs ...*kgo.Record) error
	SetOffsets(setOffsets map[string]map[int32]kgo.EpochOffset)
	Close()
}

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

type kafkaBus struct {
	client  *kgo.Client
	cfg     eventbus.KafkaConfig
	dlqCfg  string
	closed  atomic.Bool
	closing atomic.Bool
	mu      sync.Mutex
	subs    []context.CancelFunc
	subsWg  sync.WaitGroup

	// Optional seams for brokerless unit tests; nil in production.
	newConsumer   func(consumeTopic, consumerGroup string, onAssigned func()) (kafkaConsumer, error)
	publishFn     func(ctx context.Context, topic string, events []eventbus.Envelope) error
	closeClientFn func()
	sleepFn       func(ctx context.Context, d time.Duration) bool
}

// producerOpts builds the producer options used by New. Keeping the option
// construction separate lets config validation be exercised without a broker.
func producerOpts(kc eventbus.KafkaConfig) []kgo.Opt { return clientOpts(kc) }

// clientOpts builds the franz-go client options from the event bus Kafka config.
func clientOpts(kc eventbus.KafkaConfig) []kgo.Opt {
	opts := []kgo.Opt{
		kgo.SeedBrokers(kc.Brokers...),
		kgo.DefaultProduceTopic(kc.Topic),
		kgo.RecordPartitioner(kgo.RoundRobinPartitioner()),
	}

	if !kc.EnableIdempotence {
		opts = append(opts, kgo.DisableIdempotentWrite())
	}

	switch kc.Compression {
	case "snappy":
		opts = append(opts, kgo.ProducerBatchCompression(kgo.SnappyCompression()))
	case "lz4":
		opts = append(opts, kgo.ProducerBatchCompression(kgo.Lz4Compression()))
	case "zstd":
		opts = append(opts, kgo.ProducerBatchCompression(kgo.ZstdCompression()))
	case "gzip":
		opts = append(opts, kgo.ProducerBatchCompression(kgo.GzipCompression()))
	default:
		opts = append(opts, kgo.ProducerBatchCompression(kgo.NoCompression()))
	}

	switch kc.Acks {
	case "0":
		opts = append(opts, kgo.RequiredAcks(kgo.NoAck()), kgo.DisableIdempotentWrite())
	case "1":
		// Idempotent writes require acks=all in franz-go, so opt out even
		// when idempotence was explicitly requested (same as acks "0").
		opts = append(opts, kgo.RequiredAcks(kgo.LeaderAck()), kgo.DisableIdempotentWrite())
	default:
		opts = append(opts, kgo.RequiredAcks(kgo.AllISRAcks()))
	}

	if kc.MaxRetries > 0 {
		opts = append(opts, kgo.RecordRetries(kc.MaxRetries), kgo.RequestRetries(kc.MaxRetries))
	}

	return opts
}

// New creates a new Kafka event bus.
// Auto-creates topics via the admin API (idempotent).
func New(_ context.Context, cfg eventbus.Config) (eventbus.Bus, error) {
	kc := cfg.Kafka
	if len(kc.Brokers) == 0 {
		return nil, fmt.Errorf("eventbus/kafka: brokers must not be empty")
	}
	if kc.Topic == "" {
		kc.Topic = cfg.Topic
	}
	if kc.Topic == "" {
		kc.Topic = "loza.events.raw"
	}
	if kc.ConsumerGroup == "" {
		kc.ConsumerGroup = cfg.ConsumerGroup
	}
	if kc.ConsumerGroup == "" {
		kc.ConsumerGroup = "loza-worker"
	}

	client, err := kgo.NewClient(clientOpts(kc)...)
	if err != nil {
		return nil, fmt.Errorf("eventbus/kafka: client: %w", err)
	}

	// Verify connectivity and create topics
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	adm := kadm.NewClient(client)

	topicNames := []string{kc.Topic}
	if cfg.DLQTopic != "" {
		topicNames = append(topicNames, cfg.DLQTopic)
	}
	resps, createErr := adm.CreateTopics(ctx, 1, 1, nil, topicNames...)
	if createErr != nil {
		client.Close()
		return nil, fmt.Errorf("eventbus/kafka: create topics: %w", createErr)
	}
	for _, resp := range resps.Sorted() {
		if resp.Err != nil && !isTopicAlreadyExists(resp.Err) {
			// kadm.CreateTopics returns per-topic errors; a TOPIC_ALREADY_EXISTS
			// (code 36) response is benign and expected on restart. Any other
			// error is fatal.
			client.Close()
			return nil, fmt.Errorf("eventbus/kafka: create topic %q: %w", resp.Topic, resp.Err)
		}
	}

	return &kafkaBus{
		client: client,
		cfg:    kc,
		dlqCfg: cfg.DLQTopic,
	}, nil
}

// firstProduceErr records the first non-nil error reported by concurrent
// produce callbacks. Produce errors within a single batch can have different
// concrete types (e.g. *kerr.Error and kgo.ErrRecordTimeout), so they must not
// be stored in a single atomic.Value: atomic.Value.CompareAndSwap panics with
// "inconsistently typed value into Value" when the new value has a different
// dynamic type than the value already stored. A mutex guarding a plain error
// avoids that panic while still keeping only the first failure.
type firstProduceErr struct {
	mu  sync.Mutex
	err error
}

func (f *firstProduceErr) set(err error) {
	if err == nil {
		return
	}
	f.mu.Lock()
	if f.err == nil {
		f.err = err
	}
	f.mu.Unlock()
}

func (f *firstProduceErr) load() error {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.err
}

// isTopicAlreadyExists reports whether err is the Kafka TOPIC_ALREADY_EXISTS
// error (code 36). The typed kerr code is used instead of matching message
// text, which can differ between broker/client versions and must not turn a
// benign "topic already exists" response into a startup failure.
func isTopicAlreadyExists(err error) bool {
	if err == nil {
		return false
	}
	var kerrErr *kerr.Error
	return errors.As(err, &kerrErr) && kerrErr.Code == kerr.TopicAlreadyExists.Code
}

func (b *kafkaBus) Publish(ctx context.Context, topic string, events []eventbus.Envelope) error {
	if b.closed.Load() || b.closing.Load() {
		return eventbus.ErrBusClosed
	}
	return b.publish(ctx, topic, events)
}

func (b *kafkaBus) publish(ctx context.Context, topic string, events []eventbus.Envelope) error {
	if b.closed.Load() {
		return eventbus.ErrBusClosed
	}

	produceTopic := topic
	if produceTopic == "" {
		produceTopic = b.cfg.Topic
	}

	if b.publishFn != nil {
		return b.publishFn(ctx, produceTopic, events)
	}

	var wg sync.WaitGroup
	var firstErr firstProduceErr

	for _, env := range events {
		data, err := json.Marshal(env)
		if err != nil {
			return fmt.Errorf("eventbus/kafka: marshal: %w", err)
		}
		wg.Add(1)
		record := &kgo.Record{
			Topic: produceTopic,
			Key:   []byte(env.ID),
			Value: data,
		}
		b.client.Produce(ctx, record, func(r *kgo.Record, err error) {
			defer wg.Done()
			firstErr.set(err)
		})
	}

	wg.Wait()
	if err := firstErr.load(); err != nil {
		return fmt.Errorf("eventbus/kafka: produce: %w", err)
	}
	return nil
}

func (b *kafkaBus) createConsumer(consumeTopic, consumerGroup string, onAssigned func()) (kafkaConsumer, error) {
	if b.newConsumer != nil {
		return b.newConsumer(consumeTopic, consumerGroup, onAssigned)
	}
	return kgo.NewClient(
		kgo.SeedBrokers(b.cfg.Brokers...),
		kgo.ConsumeTopics(consumeTopic),
		kgo.ConsumerGroup(consumerGroup),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()),
		kgo.DisableAutoCommit(),
		kgo.SessionTimeout(45*time.Second),
		kgo.OnPartitionsAssigned(func(_ context.Context, _ *kgo.Client, _ map[string][]int32) {
			onAssigned()
		}),
		kgo.OnPartitionsRevoked(func(_ context.Context, _ *kgo.Client, _ map[string][]int32) {}),
		kgo.OnPartitionsLost(func(_ context.Context, _ *kgo.Client, _ map[string][]int32) {}),
	)
}

func (b *kafkaBus) sleep(ctx context.Context, d time.Duration) bool {
	if b.sleepFn != nil {
		return b.sleepFn(ctx, d)
	}
	return sleepWithContext(ctx, d)
}

func (b *kafkaBus) Subscribe(ctx context.Context, topic string, group string, handler eventbus.Handler) error {
	if b.closed.Load() || b.closing.Load() {
		return eventbus.ErrBusClosed
	}

	consumeTopic := topic
	if consumeTopic == "" {
		consumeTopic = b.cfg.Topic
	}
	consumerGroup := group
	if consumerGroup == "" {
		consumerGroup = b.cfg.ConsumerGroup
	}

	ready := make(chan struct{})
	var once sync.Once
	onAssigned := func() {
		once.Do(func() { close(ready) })
	}

	consumer, err := b.createConsumer(consumeTopic, consumerGroup, onAssigned)
	if err != nil {
		return fmt.Errorf("eventbus/kafka: consumer: %w", err)
	}

	subCtx, cancel := context.WithCancel(ctx)
	b.mu.Lock()
	if b.closed.Load() || b.closing.Load() {
		b.mu.Unlock()
		cancel()
		consumer.Close()
		return eventbus.ErrBusClosed
	}
	b.subs = append(b.subs, cancel)
	b.subsWg.Add(1)
	b.mu.Unlock()

	go func() {
		defer b.subsWg.Done()
		defer consumer.Close()
		b.consume(subCtx, consumer, handler)
	}()

	// Wait for the consumer group to join and partitions to be assigned.
	// This callback fires inside PollFetches during the group join protocol.
	timer := time.NewTimer(subscribeReadyTimeout)
	defer timer.Stop()
	select {
	case <-ready:
		return nil
	case <-timer.C:
		cancel()
		return fmt.Errorf("eventbus/kafka: subscribe timeout: consumer group did not become ready within 30s")
	case <-subCtx.Done():
		cancel()
		if ctx.Err() != nil {
			return ctx.Err()
		}
		return eventbus.ErrBusClosed
	}
}

func (b *kafkaBus) consume(subCtx context.Context, consumer kafkaConsumer, handler eventbus.Handler) {
	backoff := consumeErrorInitialBackoff
	for {
		if subCtx.Err() != nil {
			return
		}
		fetches := consumer.PollFetches(subCtx)
		if subCtx.Err() != nil {
			return
		}
		if fetches.IsClientClosed() {
			return
		}

		hasErr := false
		for _, fe := range fetches.Errors() {
			if errors.Is(fe.Err, context.Canceled) && subCtx.Err() != nil {
				return
			}
			hasErr = true
			log.Error().
				Err(fe.Err).
				Str("topic", fe.Topic).
				Int32("partition", fe.Partition).
				Msg("kafka fetch error")
		}

		rewindOffsets := make(map[string]map[int32]kgo.EpochOffset)
		fetches.EachPartition(func(p kgo.FetchTopicPartition) {
			if subCtx.Err() != nil || p.Err != nil {
				return
			}
			for _, rec := range p.Records {
				if subCtx.Err() != nil {
					return
				}
				if !b.processRecord(subCtx, consumer, rec, handler) {
					if subCtx.Err() != nil {
						return
					}
					if rewindOffsets[p.Topic] == nil {
						rewindOffsets[p.Topic] = make(map[int32]kgo.EpochOffset)
					}
					rewindOffsets[p.Topic][p.Partition] = kgo.NewOffset().At(rec.Offset).EpochOffset()
					hasErr = true
					break
				}
			}
		})

		if subCtx.Err() != nil {
			return
		}

		if len(rewindOffsets) > 0 {
			consumer.SetOffsets(rewindOffsets)
		}

		if hasErr {
			if !b.sleep(subCtx, backoff) {
				return
			}
			backoff *= 2
			if backoff > consumeErrorMaxBackoff {
				backoff = consumeErrorMaxBackoff
			}
		} else {
			backoff = consumeErrorInitialBackoff
		}
	}
}

// processRecord processes a single fetched record in strict partition order.
// It returns true if the record was committed (directly or after DLQ publish)
// and false if the partition must halt and rewind to rec.Offset.
func (b *kafkaBus) processRecord(
	ctx context.Context,
	consumer kafkaConsumer,
	rec *kgo.Record,
	handler eventbus.Handler,
) bool {
	var env eventbus.Envelope
	if err := json.Unmarshal(rec.Value, &env); err != nil {
		ts := rec.Timestamp
		if ts.IsZero() {
			ts = time.Now().UTC()
		}
		rawEnv := eventbus.Envelope{
			ID:        string(rec.Key),
			Timestamp: ts,
			Body:      append([]byte(nil), rec.Value...),
			Headers:   map[string]string{"original_topic": rec.Topic},
		}
		return b.deadLetterAndCommit(ctx, consumer, rec, rawEnv, fmt.Errorf("eventbus/kafka: unmarshal record: %w", err))
	}

	msg := &message{
		id:       env.ID,
		topic:    rec.Topic,
		envelope: env,
		consumer: consumer,
		rec:      rec,
	}

	handlerErr := handler(ctx, msg)
	acked, ackErr, nacked, nackErr := msg.state()

	switch {
	case acked:
		// Already committed once inside msg.Ack; do not commit a second time.
		return true
	case ackErr != nil:
		log.Error().
			Err(ackErr).
			Str("topic", rec.Topic).
			Int32("partition", rec.Partition).
			Int64("offset", rec.Offset).
			Msg("failed to commit record during Ack, halting partition")
		return false
	case nacked:
		cause := nackErr
		if cause == nil {
			cause = handlerErr
		}
		if cause == nil {
			cause = errNackWithoutCause
		}
		return b.deadLetterAndCommit(ctx, consumer, rec, env, cause)
	case handlerErr != nil:
		if ctx.Err() != nil && (errors.Is(handlerErr, context.Canceled) || errors.Is(handlerErr, context.DeadlineExceeded)) {
			// Consumer is shutting down; leave uncommitted for redelivery.
			return false
		}
		return b.deadLetterAndCommit(ctx, consumer, rec, env, handlerErr)
	default:
		if err := consumer.CommitRecords(ctx, rec); err != nil {
			log.Error().
				Err(err).
				Str("topic", rec.Topic).
				Int32("partition", rec.Partition).
				Int64("offset", rec.Offset).
				Msg("failed to commit record, halting partition")
			return false
		}
		return true
	}
}

func (b *kafkaBus) deadLetterAndCommit(
	ctx context.Context,
	consumer kafkaConsumer,
	rec *kgo.Record,
	env eventbus.Envelope,
	cause error,
) bool {
	dlqCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), dlqPublishTimeout)
	defer cancel()

	if dlqErr := b.publishDLQ(dlqCtx, env, cause); dlqErr != nil {
		log.Error().
			Err(dlqErr).
			Str("topic", rec.Topic).
			Int32("partition", rec.Partition).
			Int64("offset", rec.Offset).
			Msg("failed to publish to DLQ, halting partition for redelivery")
		return false
	}

	if commitErr := consumer.CommitRecords(dlqCtx, rec); commitErr != nil {
		log.Error().
			Err(commitErr).
			Str("topic", rec.Topic).
			Int32("partition", rec.Partition).
			Int64("offset", rec.Offset).
			Msg("failed to commit record after DLQ publish, halting partition")
		return false
	}
	return true
}

func (b *kafkaBus) Close(ctx context.Context) error {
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
	if b.closeClientFn != nil {
		b.closeClientFn()
	}
	if b.client != nil {
		b.client.Close()
	}
	return waitErr
}

func (b *kafkaBus) Health(ctx context.Context) eventbus.Health {
	if b.closed.Load() || b.closing.Load() {
		return eventbus.Health{OK: false, Detail: "closed"}
	}
	// Verify broker connectivity by requesting metadata
	adm := kadm.NewClient(b.client)
	topics, err := adm.ListTopics(ctx)
	if err != nil {
		return eventbus.Health{OK: false, Detail: fmt.Sprintf("broker unreachable: %v", err)}
	}
	_ = topics
	return eventbus.Health{OK: true}
}

func (b *kafkaBus) PublishDLQ(ctx context.Context, original eventbus.Envelope, reason error) error {
	if b.closed.Load() || b.closing.Load() {
		return eventbus.ErrBusClosed
	}
	return b.publishDLQ(ctx, original, reason)
}

func (b *kafkaBus) publishDLQ(ctx context.Context, original eventbus.Envelope, reason error) error {
	dlqTopic := b.dlqCfg
	if dlqTopic == "" {
		dlqTopic = "loza.events.dlq"
	}
	headers := make(map[string]string, len(original.Headers)+2)
	for k, v := range original.Headers {
		headers[k] = v
	}
	headers["dlq_reason"] = eventbus.DLQReasonString(reason)
	headers["dlq_time"] = time.Now().UTC().Format(time.RFC3339Nano)
	original.Headers = headers
	return b.publish(ctx, dlqTopic, []eventbus.Envelope{original})
}

type message struct {
	id       string
	topic    string
	envelope eventbus.Envelope
	consumer kafkaConsumer
	rec      *kgo.Record

	mu      sync.Mutex
	acked   bool
	ackErr  error
	nacked  bool
	nackErr error
}

func (m *message) ID() string                  { return m.id }
func (m *message) Topic() string               { return m.topic }
func (m *message) Envelope() eventbus.Envelope { return m.envelope }

func (m *message) Ack(ctx context.Context) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.acked || m.nacked {
		return nil
	}
	if err := m.consumer.CommitRecords(ctx, m.rec); err != nil {
		m.ackErr = err
		return err
	}
	m.acked = true
	m.ackErr = nil
	return nil
}

func (m *message) Nack(_ context.Context, err error) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.acked || m.nacked {
		return nil
	}
	m.nacked = true
	m.nackErr = err
	return nil
}

func (m *message) state() (acked bool, ackErr error, nacked bool, nackErr error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.acked, m.ackErr, m.nacked, m.nackErr
}

var _ eventbus.Bus = (*kafkaBus)(nil)
var _ eventbus.DeadLetterPublisher = (*kafkaBus)(nil)

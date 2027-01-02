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

// kafkaAdmin is the narrow subset of *kadm.Client used for topic creation.
type kafkaAdmin interface {
	CreateTopics(ctx context.Context, partitions int32, replicationFactor int16, configs map[string]*string, topics ...string) (kadm.CreateTopicResponses, error)
}

func topicCreationParams(kc eventbus.KafkaConfig) (partitions int32, replicationFactor int16) {
	partitions = int32(kc.Partitions)
	if partitions <= 0 {
		partitions = 1
	}
	replicationFactor = int16(kc.ReplicationFactor)
	if replicationFactor <= 0 {
		replicationFactor = 1
	}
	return partitions, replicationFactor
}

func ensureTopics(ctx context.Context, adm kafkaAdmin, kc eventbus.KafkaConfig, topicNames ...string) error {
	partitions, replicationFactor := topicCreationParams(kc)
	resps, createErr := adm.CreateTopics(ctx, partitions, replicationFactor, nil, topicNames...)
	if createErr != nil {
		return fmt.Errorf("eventbus/kafka: create topics: %w", createErr)
	}
	for _, resp := range resps.Sorted() {
		if resp.Err != nil && !isTopicAlreadyExists(resp.Err) {
			// kadm.CreateTopics returns per-topic errors; a TOPIC_ALREADY_EXISTS
			// (code 36) response is benign and expected on restart. Any other
			// error is fatal.
			return fmt.Errorf("eventbus/kafka: create topic %q: %w", resp.Topic, resp.Err)
		}
	}
	return nil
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
	if err := ensureTopics(ctx, adm, kc, topicNames...); err != nil {
		client.Close()
		return nil, err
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
	return b.subscribe(ctx, topic, group, handler, false)
}

// SubscribeExplicitAck implements eventbus.ExplicitAckSubscriber, delivering
// fetched records to handler without auto-committing on nil return so callers
// can batch-process and settle via AckBatch / Ack / Nack.
func (b *kafkaBus) SubscribeExplicitAck(ctx context.Context, topic string, group string, handler eventbus.Handler) error {
	return b.subscribe(ctx, topic, group, handler, true)
}

func (b *kafkaBus) subscribe(ctx context.Context, topic string, group string, handler eventbus.Handler, explicitAck bool) error {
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
		if explicitAck {
			b.consumeExplicitAck(subCtx, consumer, handler)
		} else {
			b.consume(subCtx, consumer, handler)
		}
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

		type partitionCommit struct {
			watermark   *kgo.Record
			firstOffset int64
		}
		var commits []partitionCommit
		rewindOffsets := make(map[string]map[int32]kgo.EpochOffset)

		fetches.EachPartition(func(p kgo.FetchTopicPartition) {
			if subCtx.Err() != nil || p.Err != nil || len(p.Records) == 0 {
				return
			}
			var highestContiguous *kgo.Record
			for _, rec := range p.Records {
				if subCtx.Err() != nil {
					break
				}
				if !b.processRecord(subCtx, consumer, rec, handler) {
					if subCtx.Err() != nil {
						break
					}
					if rewindOffsets[p.Topic] == nil {
						rewindOffsets[p.Topic] = make(map[int32]kgo.EpochOffset)
					}
					rewindOffsets[p.Topic][p.Partition] = kgo.NewOffset().At(rec.Offset).EpochOffset()
					hasErr = true
					break
				}
				highestContiguous = rec
			}
			if highestContiguous != nil {
				commits = append(commits, partitionCommit{
					watermark:   highestContiguous,
					firstOffset: p.Records[0].Offset,
				})
			}
		})

		if subCtx.Err() != nil {
			return
		}

		if len(commits) > 0 {
			watermarks := make([]*kgo.Record, len(commits))
			for i, c := range commits {
				watermarks[i] = c.watermark
			}
			commitCtx, cancelCommit := context.WithTimeout(context.WithoutCancel(subCtx), dlqPublishTimeout)
			commitErr := consumer.CommitRecords(commitCtx, watermarks...)
			cancelCommit()
			if commitErr != nil {
				hasErr = true
				log.Error().Err(commitErr).Int("partitions", len(watermarks)).
					Msg("failed to commit kafka batch watermarks, rewinding partitions")
				for _, c := range commits {
					if rewindOffsets[c.watermark.Topic] == nil {
						rewindOffsets[c.watermark.Topic] = make(map[int32]kgo.EpochOffset)
					}
					rewindOffsets[c.watermark.Topic][c.watermark.Partition] = kgo.NewOffset().At(c.firstOffset).EpochOffset()
				}
			}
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

type explicitBatchTracker struct {
	remaining atomic.Int64
	done      chan struct{}
	doneOnce  sync.Once
	mu        sync.Mutex
	rewinds   map[string]map[int32]kgo.EpochOffset
}

func newExplicitBatchTracker(count int64) *explicitBatchTracker {
	t := &explicitBatchTracker{
		done: make(chan struct{}),
	}
	t.remaining.Store(count)
	if count == 0 {
		t.doneOnce.Do(func() { close(t.done) })
	}
	return t
}

func (t *explicitBatchTracker) markSettled() {
	if t.remaining.Add(-1) <= 0 {
		t.doneOnce.Do(func() { close(t.done) })
	}
}

func (t *explicitBatchTracker) recordRewind(rec *kgo.Record) {
	t.mu.Lock()
	if t.rewinds == nil {
		t.rewinds = make(map[string]map[int32]kgo.EpochOffset)
	}
	parts := t.rewinds[rec.Topic]
	if parts == nil {
		parts = make(map[int32]kgo.EpochOffset)
		t.rewinds[rec.Topic] = parts
	}
	if cur, exists := parts[rec.Partition]; !exists || rec.Offset < cur.Offset {
		parts[rec.Partition] = kgo.NewOffset().At(rec.Offset).EpochOffset()
	}
	t.mu.Unlock()
}

func (t *explicitBatchTracker) takeRewinds() map[string]map[int32]kgo.EpochOffset {
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.rewinds
}

func (b *kafkaBus) consumeExplicitAck(subCtx context.Context, consumer kafkaConsumer, handler eventbus.Handler) {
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

		var validMsgs []*message
		var dlqCommits []*kgo.Record
		rewindOffsets := make(map[string]map[int32]kgo.EpochOffset)

		fetches.EachPartition(func(p kgo.FetchTopicPartition) {
			if subCtx.Err() != nil || p.Err != nil {
				return
			}
			for _, rec := range p.Records {
				if subCtx.Err() != nil {
					break
				}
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
					if !b.deadLetterOnly(subCtx, rec, rawEnv, fmt.Errorf("eventbus/kafka: unmarshal record: %w", err)) {
						if rewindOffsets[p.Topic] == nil {
							rewindOffsets[p.Topic] = make(map[int32]kgo.EpochOffset)
						}
						rewindOffsets[p.Topic][p.Partition] = kgo.NewOffset().At(rec.Offset).EpochOffset()
						hasErr = true
						break
					}
					dlqCommits = append(dlqCommits, rec)
					continue
				}
				validMsgs = append(validMsgs, &message{
					id:          env.ID,
					topic:       rec.Topic,
					envelope:    env,
					consumer:    consumer,
					rec:         rec,
					bus:         b,
					explicitAck: true,
				})
			}
		})

		if subCtx.Err() != nil {
			return
		}

		if len(dlqCommits) > 0 {
			commitCtx, cancelCommit := context.WithTimeout(context.WithoutCancel(subCtx), dlqPublishTimeout)
			_ = consumer.CommitRecords(commitCtx, coalesceKafkaWatermarks(dlqCommits)...)
			cancelCommit()
		}

		if len(validMsgs) > 0 {
			tracker := newExplicitBatchTracker(int64(len(validMsgs)))
			for _, msg := range validMsgs {
				msg.batch = tracker
			}
			for i, msg := range validMsgs {
				if err := handler(subCtx, msg); err != nil {
					for j := i; j < len(validMsgs); j++ {
						tracker.recordRewind(validMsgs[j].rec)
						tracker.markSettled()
					}
					break
				}
			}
			select {
			case <-tracker.done:
			case <-subCtx.Done():
				return
			}
			for topic, parts := range tracker.takeRewinds() {
				if rewindOffsets[topic] == nil {
					rewindOffsets[topic] = make(map[int32]kgo.EpochOffset)
				}
				for part, eo := range parts {
					if cur, exists := rewindOffsets[topic][part]; !exists || eo.Offset < cur.Offset {
						rewindOffsets[topic][part] = eo
					}
				}
				hasErr = true
			}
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
// It returns true if the record succeeded (or was routed to DLQ) and is eligible
// for the partition's contiguous batch commit watermark, and false if the
// partition must halt and rewind to rec.Offset.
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
		return b.deadLetterOnly(ctx, rec, rawEnv, fmt.Errorf("eventbus/kafka: unmarshal record: %w", err))
	}

	msg := &message{
		id:          env.ID,
		topic:       rec.Topic,
		envelope:    env,
		consumer:    consumer,
		rec:         rec,
		batchCommit: true,
	}

	handlerErr := handler(ctx, msg)
	acked, ackErr, nacked, nackErr := msg.state()

	switch {
	case acked:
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
		return b.deadLetterOnly(ctx, rec, env, cause)
	case handlerErr != nil:
		if ctx.Err() != nil && (errors.Is(handlerErr, context.Canceled) || errors.Is(handlerErr, context.DeadlineExceeded)) {
			// Consumer is shutting down; leave uncommitted for redelivery.
			return false
		}
		return b.deadLetterOnly(ctx, rec, env, handlerErr)
	default:
		return true
	}
}

func (b *kafkaBus) deadLetterOnly(
	ctx context.Context,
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
	return true
}

func coalesceKafkaWatermarks(records []*kgo.Record) []*kgo.Record {
	type tpKey struct {
		topic     string
		partition int32
	}
	highest := make(map[tpKey]*kgo.Record)
	order := make([]tpKey, 0)
	for _, rec := range records {
		if rec == nil {
			continue
		}
		key := tpKey{topic: rec.Topic, partition: rec.Partition}
		if cur, ok := highest[key]; !ok {
			highest[key] = rec
			order = append(order, key)
		} else if rec.Offset > cur.Offset {
			highest[key] = rec
		}
	}
	out := make([]*kgo.Record, 0, len(order))
	for _, key := range order {
		out = append(out, highest[key])
	}
	return out
}

// AckBatch implements eventbus.BatchAcker by committing only the highest
// offset per (topic, partition) in a single CommitRecords call per consumer.
func (b *kafkaBus) AckBatch(ctx context.Context, msgs []eventbus.Message) error {
	if len(msgs) == 0 {
		return nil
	}
	type consumerGroup struct {
		consumer kafkaConsumer
		records  []*kgo.Record
		messages []*message
	}
	groups := make(map[kafkaConsumer]*consumerGroup)
	var order []kafkaConsumer
	var firstErr error

	for _, msg := range msgs {
		km, ok := msg.(*message)
		if !ok {
			if err := msg.Ack(ctx); err != nil && firstErr == nil {
				firstErr = err
			}
			continue
		}
		km.mu.Lock()
		if km.acked || km.nacked {
			km.mu.Unlock()
			continue
		}
		km.acked = true
		km.mu.Unlock()

		cg, exists := groups[km.consumer]
		if !exists {
			cg = &consumerGroup{consumer: km.consumer}
			groups[km.consumer] = cg
			order = append(order, km.consumer)
		}
		cg.records = append(cg.records, km.rec)
		cg.messages = append(cg.messages, km)
	}

	for _, consumer := range order {
		cg := groups[consumer]
		watermarks := coalesceKafkaWatermarks(cg.records)
		err := consumer.CommitRecords(ctx, watermarks...)
		if err != nil && firstErr == nil {
			firstErr = err
		}
		for _, km := range cg.messages {
			if err != nil {
				km.mu.Lock()
				km.acked = false
				km.ackErr = err
				km.mu.Unlock()
				if km.batch != nil {
					km.batch.recordRewind(km.rec)
				}
			}
			if km.batch != nil {
				km.batch.markSettled()
			}
		}
	}
	return firstErr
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
	id          string
	topic       string
	envelope    eventbus.Envelope
	consumer    kafkaConsumer
	rec         *kgo.Record
	bus         *kafkaBus
	batchCommit bool
	explicitAck bool
	batch       *explicitBatchTracker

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
	if m.acked || m.nacked {
		m.mu.Unlock()
		return nil
	}
	if m.batchCommit {
		m.acked = true
		m.ackErr = nil
		m.mu.Unlock()
		return nil
	}
	m.acked = true
	m.mu.Unlock()

	if err := m.consumer.CommitRecords(ctx, m.rec); err != nil {
		m.mu.Lock()
		m.acked = false
		m.ackErr = err
		m.mu.Unlock()
		if m.batch != nil {
			m.batch.recordRewind(m.rec)
			m.batch.markSettled()
		}
		return err
	}
	if m.batch != nil {
		m.batch.markSettled()
	}
	return nil
}

func (m *message) Nack(ctx context.Context, err error) error {
	m.mu.Lock()
	if m.acked || m.nacked {
		m.mu.Unlock()
		return nil
	}
	m.nacked = true
	m.nackErr = err
	explicit := m.explicitAck
	m.mu.Unlock()

	if explicit && m.bus != nil {
		cause := err
		if cause == nil {
			cause = errNackWithoutCause
		}
		if m.bus.deadLetterOnly(ctx, m.rec, m.envelope, cause) {
			commitCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), dlqPublishTimeout)
			commitErr := m.consumer.CommitRecords(commitCtx, m.rec)
			cancel()
			if commitErr != nil && m.batch != nil {
				m.batch.recordRewind(m.rec)
			}
		} else if m.batch != nil {
			m.batch.recordRewind(m.rec)
		}
		if m.batch != nil {
			m.batch.markSettled()
		}
	}
	return nil
}

func (m *message) state() (acked bool, ackErr error, nacked bool, nackErr error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.acked, m.ackErr, m.nacked, m.nackErr
}

var _ eventbus.Bus = (*kafkaBus)(nil)
var _ eventbus.DeadLetterPublisher = (*kafkaBus)(nil)
var _ eventbus.ExplicitAckSubscriber = (*kafkaBus)(nil)
var _ eventbus.BatchAcker = (*kafkaBus)(nil)

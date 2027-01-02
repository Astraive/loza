package kafka

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"sync"
	"sync/atomic"
	"testing"
	"time"
	"unsafe"

	"github.com/astraive/loza/collector/internal/eventbus"
	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
)

type errTypeA struct{ msg string }

func (e errTypeA) Error() string { return e.msg }

type errTypeB struct{ msg string }

func (e errTypeB) Error() string { return e.msg }

// clientRetryConfig creates a franz-go client from opts and reads back the
// effective record/request retry limits from its internal config. franz-go
// does not expose these values publicly, so reflection is used to assert the
// options produced by clientOpts are actually applied.
func clientRetryConfig(t *testing.T, opts ...kgo.Opt) (recordRetries, requestRetries int64) {
	t.Helper()
	client, err := kgo.NewClient(opts...)
	if err != nil {
		t.Fatalf("new franz-go client: %v", err)
	}
	defer client.Close()

	cfg := reflect.ValueOf(client).Elem().FieldByName("cfg")
	if !cfg.IsValid() {
		t.Fatal("franz-go client config field not found")
	}
	readInt64 := func(name string) int64 {
		f := cfg.FieldByName(name)
		if !f.IsValid() {
			t.Fatalf("franz-go config field %q not found", name)
		}
		return reflect.NewAt(f.Type(), unsafe.Pointer(f.UnsafeAddr())).Elem().Int()
	}
	return readInt64("recordRetries"), readInt64("retries")
}

func TestClientOptsAppliesMaxRetries(t *testing.T) {
	const maxRetries = 7
	recordRetries, requestRetries := clientRetryConfig(t, clientOpts(eventbus.KafkaConfig{
		Brokers:    []string{"127.0.0.1:9092"},
		Topic:      "loza.events.raw",
		MaxRetries: maxRetries,
	})...)
	if recordRetries != maxRetries {
		t.Errorf("record retries = %d, want %d", recordRetries, maxRetries)
	}
	if requestRetries != maxRetries {
		t.Errorf("request retries = %d, want %d", requestRetries, maxRetries)
	}
}

func TestClientOptsLeavesDefaultsWhenMaxRetriesUnset(t *testing.T) {
	wantRecordRetries, wantRequestRetries := clientRetryConfig(t, kgo.SeedBrokers("127.0.0.1:9092"))
	recordRetries, requestRetries := clientRetryConfig(t, clientOpts(eventbus.KafkaConfig{
		Brokers: []string{"127.0.0.1:9092"},
		Topic:   "loza.events.raw",
	})...)
	if recordRetries != wantRecordRetries {
		t.Errorf("record retries = %d, want default %d", recordRetries, wantRecordRetries)
	}
	if requestRetries != wantRequestRetries {
		t.Errorf("request retries = %d, want default %d", requestRetries, wantRequestRetries)
	}
}

func TestKafkaRequiresBrokers(t *testing.T) {
	ctx := context.Background()
	_, err := New(ctx, eventbus.Config{
		Type:  "kafka",
		Kafka: eventbus.KafkaConfig{},
	})
	if err == nil {
		t.Error("expected error for empty brokers")
	}
}

// Regression test for #499: idempotence combined with a non-"all" acks mode
// must produce a valid franz-go client instead of failing New with
// "idempotency requires acks=all".
func TestProducerOptsIdempotenceWithNonAllAcks(t *testing.T) {
	for _, acks := range []string{"0", "1"} {
		t.Run("acks="+acks, func(t *testing.T) {
			kc := eventbus.KafkaConfig{
				Brokers:           []string{"127.0.0.1:9092"},
				Topic:             "loza.test",
				Acks:              acks,
				EnableIdempotence: true,
			}
			client, err := kgo.NewClient(producerOpts(kc)...)
			if err != nil {
				t.Fatalf("kgo.NewClient with idempotence and acks=%q: %v", acks, err)
			}
			client.Close()
		})
	}
}

func TestKafkaRequiresConnection(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping kafka integration test in short mode")
	}
	ctx := context.Background()
	_, err := New(ctx, eventbus.Config{
		Type: "kafka",
		Kafka: eventbus.KafkaConfig{
			Brokers: []string{"127.0.0.1:9092"},
			Topic:   "loza.test.conn",
		},
	})
	if err != nil {
		t.Skipf("kafka not available: %v", err)
	}
}

func TestKafkaBusContract(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping kafka integration test in short mode")
	}
	ctx := context.Background()

	// Use unique topic and consumer group per test run to avoid stale group state
	uniqueID := fmt.Sprintf("%d", time.Now().UnixNano())
	topic := "loza.test.contract." + uniqueID
	group := "loza-test-group." + uniqueID

	bus, err := New(ctx, eventbus.Config{
		Type:          "kafka",
		Topic:         topic,
		ConsumerGroup: group,
		Kafka: eventbus.KafkaConfig{
			Brokers:       []string{"127.0.0.1:9092"},
			Topic:         topic,
			ConsumerGroup: group,
			Acks:          "all",
		},
	})
	if err != nil {
		t.Skipf("kafka not available: %v", err)
	}
	defer bus.Close(ctx)

	done := make(chan struct{})
	handler := func(_ context.Context, msg eventbus.Message) error {
		close(done)
		return msg.Ack(ctx)
	}

	if err := bus.Subscribe(ctx, topic, group, handler); err != nil {
		t.Fatalf("subscribe: %v", err)
	}

	envelopes := []eventbus.Envelope{
		{ID: "kafka-1", Event: "test.event", Timestamp: time.Now(), Body: []byte(`{"x":1}`)},
	}
	if err := bus.Publish(ctx, topic, envelopes); err != nil {
		t.Fatalf("publish: %v", err)
	}

	select {
	case <-done:
	case <-time.After(15 * time.Second):
		t.Fatal("timeout waiting for message")
	}
}

// TestPublishFirstErrHandlesDifferingErrorTypes reproduces the scenario that
// previously panicked in Publish: concurrent produce callbacks reporting
// errors whose concrete (dynamic) types differ. Storing such errors in a
// single atomic.Value makes CompareAndSwap panic with "inconsistently typed
// value into Value". The recorder must accept mixed error types without
// panicking and still return a non-nil error.
func TestPublishFirstErrHandlesDifferingErrorTypes(t *testing.T) {
	errs := []error{
		errTypeA{"a"},                          // distinct struct type
		errTypeB{"b"},                          // another distinct struct type
		errors.New("c"),                        // *errors.errorString
		fmt.Errorf("d: %w", errTypeA{"inner"}), // *fmt.wrapError
	}

	var first firstProduceErr
	const calls = 200
	var wg sync.WaitGroup
	for i := 0; i < calls; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			first.set(errs[i%len(errs)])
		}(i)
	}
	wg.Wait()

	if got := first.load(); got == nil {
		t.Fatal("expected an error to be recorded")
	}
}

// TestPublishFirstErrKeepsFirstError verifies that nil errors are ignored and
// that the first non-nil error is preserved even when a later error has a
// different concrete type.
func TestPublishFirstErrKeepsFirstError(t *testing.T) {
	var first firstProduceErr
	first.set(nil)
	if got := first.load(); got != nil {
		t.Fatalf("expected nil error, got %v", got)
	}

	want := errTypeA{"first"}
	first.set(want)
	first.set(errTypeB{"second"})
	if got := first.load(); got != want {
		t.Fatalf("first error not preserved: got %v (type %T), want %v", got, got, want)
	}
}

func TestIsTopicAlreadyExists(t *testing.T) {
	tests := []struct {
		name string
		err  error
		want bool
	}{
		{
			name: "typed kerr code 36",
			err:  kerr.TopicAlreadyExists,
			want: true,
		},
		{
			// Regression: a code-36 error whose message text does not contain
			// "TOPIC_ALREADY_EXISTS" must still be treated as benign. The old
			// string-matching check classified this as a fatal startup error.
			name: "code 36 with different message text",
			err: &kerr.Error{
				Code:        kerr.TopicAlreadyExists.Code,
				Message:     "TOPIC_EXISTS",
				Description: "the topic is already present",
			},
			want: true,
		},
		{
			name: "wrapped code 36 error",
			err:  fmt.Errorf("create topic: %w", kerr.TopicAlreadyExists),
			want: true,
		},
		{
			name: "different typed kafka error",
			err:  kerr.UnknownTopicOrPartition,
			want: false,
		},
		{
			// Regression: a non-kafka error merely mentioning the string must
			// not be mistaken for a benign topic-exists response.
			name: "plain error containing the old marker string",
			err:  errors.New("TOPIC_ALREADY_EXISTS is not a kafka error type"),
			want: false,
		},
		{
			name: "nil error",
			err:  nil,
			want: false,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := isTopicAlreadyExists(tt.err); got != tt.want {
				t.Errorf("isTopicAlreadyExists(%v) = %v, want %v", tt.err, got, tt.want)
			}
		})
	}
}

type fakeKafkaConsumer struct {
	mu           sync.Mutex
	onAssigned   func()
	polls        []kgo.Fetches
	pollIdx      int
	pollDone     chan struct{}
	commitErr    func(rec *kgo.Record) error
	commitCalls  int
	committed    []*kgo.Record
	setOffsets   []map[string]map[int32]kgo.EpochOffset
	closed       atomic.Bool
	closeCount   atomic.Int32
	onSetOffsets func()
}

func (f *fakeKafkaConsumer) PollFetches(ctx context.Context) kgo.Fetches {
	f.mu.Lock()
	if f.onAssigned != nil {
		f.onAssigned()
	}
	if f.pollIdx < len(f.polls) {
		fetches := f.polls[f.pollIdx]
		f.pollIdx++
		f.mu.Unlock()
		return fetches
	}
	done := f.pollDone
	f.mu.Unlock()

	if done != nil {
		select {
		case <-done:
		default:
			close(done)
		}
	}
	<-ctx.Done()
	return kgo.NewErrFetch(ctx.Err())
}

func (f *fakeKafkaConsumer) CommitRecords(_ context.Context, rs ...*kgo.Record) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.commitCalls++
	for _, r := range rs {
		if f.commitErr != nil {
			if err := f.commitErr(r); err != nil {
				return err
			}
		}
		f.committed = append(f.committed, r)
	}
	return nil
}

func (f *fakeKafkaConsumer) SetOffsets(setOffsets map[string]map[int32]kgo.EpochOffset) {
	f.mu.Lock()
	copied := make(map[string]map[int32]kgo.EpochOffset, len(setOffsets))
	for topic, parts := range setOffsets {
		copied[topic] = make(map[int32]kgo.EpochOffset, len(parts))
		for part, eo := range parts {
			copied[topic][part] = eo
		}
	}
	f.setOffsets = append(f.setOffsets, copied)
	cb := f.onSetOffsets
	f.mu.Unlock()
	if cb != nil {
		cb()
	}
}

func (f *fakeKafkaConsumer) Close() {
	f.closed.Store(true)
	f.closeCount.Add(1)
}

func (f *fakeKafkaConsumer) committedOffsets() []int64 {
	f.mu.Lock()
	defer f.mu.Unlock()
	out := make([]int64, len(f.committed))
	for i, r := range f.committed {
		out[i] = r.Offset
	}
	return out
}

func (f *fakeKafkaConsumer) recordedSetOffsets() []map[string]map[int32]kgo.EpochOffset {
	f.mu.Lock()
	defer f.mu.Unlock()
	out := make([]map[string]map[int32]kgo.EpochOffset, len(f.setOffsets))
	copy(out, f.setOffsets)
	return out
}

func makeEnvelopeRecord(t *testing.T, topic string, partition int32, offset int64, id string) *kgo.Record {
	t.Helper()
	data, err := json.Marshal(eventbus.Envelope{
		ID:        id,
		Event:     "test.event",
		Timestamp: time.Now().UTC(),
		Body:      []byte(`{"ok":true}`),
	})
	if err != nil {
		t.Fatalf("marshal envelope: %v", err)
	}
	return &kgo.Record{
		Topic:     topic,
		Partition: partition,
		Offset:    offset,
		Key:       []byte(id),
		Value:     data,
	}
}

func makeFetches(topic string, partitions ...kgo.FetchPartition) kgo.Fetches {
	return kgo.Fetches{
		{
			Topics: []kgo.FetchTopic{
				{
					Topic:      topic,
					Partitions: partitions,
				},
			},
		},
	}
}

func TestConsumeHaltsAndRewindsOnUnmarshalFailureWithFailingDLQ(t *testing.T) {
	const topic = "loza.events.raw"
	rec1 := &kgo.Record{
		Topic:     topic,
		Partition: 0,
		Offset:    10,
		Key:       []byte("bad-1"),
		Value:     []byte("{not-json"),
	}
	rec2 := makeEnvelopeRecord(t, topic, 0, 11, "good-2")

	pollDone := make(chan struct{})
	fc := &fakeKafkaConsumer{
		polls: []kgo.Fetches{
			makeFetches(topic, kgo.FetchPartition{
				Partition: 0,
				Records:   []*kgo.Record{rec1, rec2},
			}),
		},
		pollDone: pollDone,
	}

	var sleepMu sync.Mutex
	var sleeps []time.Duration
	var dlqCalls atomic.Int32
	var handlerCalls atomic.Int32

	bus := &kafkaBus{
		cfg:    eventbus.KafkaConfig{Topic: topic, ConsumerGroup: "g1"},
		dlqCfg: "loza.events.dlq",
		newConsumer: func(_, _ string, onAssigned func()) (kafkaConsumer, error) {
			fc.onAssigned = onAssigned
			return fc, nil
		},
		publishFn: func(_ context.Context, _ string, _ []eventbus.Envelope) error {
			dlqCalls.Add(1)
			return errors.New("dlq unavailable")
		},
		sleepFn: func(_ context.Context, d time.Duration) bool {
			sleepMu.Lock()
			sleeps = append(sleeps, d)
			sleepMu.Unlock()
			return true
		},
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	err := bus.Subscribe(ctx, topic, "g1", func(_ context.Context, _ eventbus.Message) error {
		handlerCalls.Add(1)
		return nil
	})
	if err != nil {
		t.Fatalf("Subscribe: %v", err)
	}

	<-pollDone
	if err := bus.Close(context.Background()); err != nil {
		t.Fatalf("Close: %v", err)
	}

	if got := dlqCalls.Load(); got != 1 {
		t.Fatalf("dlqCalls = %d, want 1", got)
	}
	if got := handlerCalls.Load(); got != 0 {
		t.Fatalf("handlerCalls = %d, want 0 (record 2 must not be processed)", got)
	}
	if got := fc.committedOffsets(); len(got) != 0 {
		t.Fatalf("committed offsets = %v, want none", got)
	}
	rewinds := fc.recordedSetOffsets()
	if len(rewinds) != 1 {
		t.Fatalf("SetOffsets calls = %d, want 1", len(rewinds))
	}
	wantEO := kgo.NewOffset().At(10).EpochOffset()
	if gotEO := rewinds[0][topic][0]; gotEO != wantEO {
		t.Fatalf("rewind offset = %+v, want %+v", gotEO, wantEO)
	}
	sleepMu.Lock()
	defer sleepMu.Unlock()
	if len(sleeps) != 1 || sleeps[0] != consumeErrorInitialBackoff {
		t.Fatalf("sleeps = %v, want [%v]", sleeps, consumeErrorInitialBackoff)
	}
}

func TestConsumeRoutesUnmarshalFailureToDLQAndContinues(t *testing.T) {
	const topic = "loza.events.raw"
	rec1 := &kgo.Record{
		Topic:     topic,
		Partition: 0,
		Offset:    10,
		Key:       []byte("bad-1"),
		Value:     []byte("{not-json"),
	}
	rec2 := makeEnvelopeRecord(t, topic, 0, 11, "good-2")

	pollDone := make(chan struct{})
	fc := &fakeKafkaConsumer{
		polls: []kgo.Fetches{
			makeFetches(topic, kgo.FetchPartition{
				Partition: 0,
				Records:   []*kgo.Record{rec1, rec2},
			}),
		},
		pollDone: pollDone,
	}

	var dlqMu sync.Mutex
	var dlqEnvs []eventbus.Envelope
	var handled []string

	bus := &kafkaBus{
		cfg:    eventbus.KafkaConfig{Topic: topic, ConsumerGroup: "g1"},
		dlqCfg: "loza.events.dlq",
		newConsumer: func(_, _ string, onAssigned func()) (kafkaConsumer, error) {
			fc.onAssigned = onAssigned
			return fc, nil
		},
		publishFn: func(_ context.Context, produceTopic string, events []eventbus.Envelope) error {
			if produceTopic != "loza.events.dlq" {
				t.Errorf("dlq topic = %q, want loza.events.dlq", produceTopic)
			}
			dlqMu.Lock()
			dlqEnvs = append(dlqEnvs, events...)
			dlqMu.Unlock()
			return nil
		},
		sleepFn: func(_ context.Context, _ time.Duration) bool { return true },
	}

	err := bus.Subscribe(context.Background(), topic, "g1", func(_ context.Context, msg eventbus.Message) error {
		handled = append(handled, msg.ID())
		return nil
	})
	if err != nil {
		t.Fatalf("Subscribe: %v", err)
	}

	<-pollDone
	if err := bus.Close(context.Background()); err != nil {
		t.Fatalf("Close: %v", err)
	}

	dlqMu.Lock()
	if len(dlqEnvs) != 1 || string(dlqEnvs[0].Body) != "{not-json" {
		dlqMu.Unlock()
		t.Fatalf("dlqEnvs = %+v, want 1 raw poison-pill envelope", dlqEnvs)
	}
	dlqMu.Unlock()

	if len(handled) != 1 || handled[0] != "good-2" {
		t.Fatalf("handled = %v, want [good-2]", handled)
	}
	if got := fc.committedOffsets(); !reflect.DeepEqual(got, []int64{11}) {
		t.Fatalf("committed offsets = %v, want [11] (highest contiguous watermark)", got)
	}
	if fc.commitCalls != 1 {
		t.Fatalf("CommitRecords calls = %d, want 1", fc.commitCalls)
	}
	if got := fc.recordedSetOffsets(); len(got) != 0 {
		t.Fatalf("SetOffsets calls = %d, want 0", len(got))
	}
}

func TestConsumeHaltsAndRewindsOnHandlerErrorWithFailingDLQ(t *testing.T) {
	const topic = "loza.events.raw"
	p0Rec1 := makeEnvelopeRecord(t, topic, 0, 20, "p0-1")
	p0Rec2 := makeEnvelopeRecord(t, topic, 0, 21, "p0-2")
	p1Rec1 := makeEnvelopeRecord(t, topic, 1, 5, "p1-1")

	pollDone := make(chan struct{})
	fc := &fakeKafkaConsumer{
		polls: []kgo.Fetches{
			makeFetches(
				topic,
				kgo.FetchPartition{Partition: 0, Records: []*kgo.Record{p0Rec1, p0Rec2}},
				kgo.FetchPartition{Partition: 1, Records: []*kgo.Record{p1Rec1}},
			),
		},
		pollDone: pollDone,
	}

	var mu sync.Mutex
	var handled []string

	bus := &kafkaBus{
		cfg:    eventbus.KafkaConfig{Topic: topic, ConsumerGroup: "g1"},
		dlqCfg: "loza.events.dlq",
		newConsumer: func(_, _ string, onAssigned func()) (kafkaConsumer, error) {
			fc.onAssigned = onAssigned
			return fc, nil
		},
		publishFn: func(_ context.Context, _ string, _ []eventbus.Envelope) error {
			return errors.New("dlq down")
		},
		sleepFn: func(_ context.Context, _ time.Duration) bool { return true },
	}

	err := bus.Subscribe(context.Background(), topic, "g1", func(_ context.Context, msg eventbus.Message) error {
		mu.Lock()
		handled = append(handled, msg.ID())
		mu.Unlock()
		if msg.ID() == "p0-1" {
			return errors.New("handler boom")
		}
		return nil
	})
	if err != nil {
		t.Fatalf("Subscribe: %v", err)
	}

	<-pollDone
	if err := bus.Close(context.Background()); err != nil {
		t.Fatalf("Close: %v", err)
	}

	mu.Lock()
	if !reflect.DeepEqual(handled, []string{"p0-1", "p1-1"}) {
		mu.Unlock()
		t.Fatalf("handled = %v, want [p0-1 p1-1] (p0-2 must be skipped)", handled)
	}
	mu.Unlock()

	if got := fc.committedOffsets(); !reflect.DeepEqual(got, []int64{5}) {
		t.Fatalf("committed offsets = %v, want [5] (only partition 1)", got)
	}
	rewinds := fc.recordedSetOffsets()
	if len(rewinds) != 1 {
		t.Fatalf("SetOffsets calls = %d, want 1", len(rewinds))
	}
	wantEO := kgo.NewOffset().At(20).EpochOffset()
	if gotEO := rewinds[0][topic][0]; gotEO != wantEO {
		t.Fatalf("partition 0 rewind = %+v, want %+v", gotEO, wantEO)
	}
	if _, ok := rewinds[0][topic][1]; ok {
		t.Fatalf("partition 1 should not be rewound: %+v", rewinds[0][topic])
	}
}

func TestConsumeHaltsAndRewindsOnNackWithFailingDLQ(t *testing.T) {
	const topic = "loza.events.raw"
	rec1 := makeEnvelopeRecord(t, topic, 0, 30, "nack-1")
	rec2 := makeEnvelopeRecord(t, topic, 0, 31, "next-2")

	pollDone := make(chan struct{})
	fc := &fakeKafkaConsumer{
		polls: []kgo.Fetches{
			makeFetches(topic, kgo.FetchPartition{
				Partition: 0,
				Records:   []*kgo.Record{rec1, rec2},
			}),
		},
		pollDone: pollDone,
	}

	var dlqReasons []string
	var handled []string

	bus := &kafkaBus{
		cfg:    eventbus.KafkaConfig{Topic: topic, ConsumerGroup: "g1"},
		dlqCfg: "loza.events.dlq",
		newConsumer: func(_, _ string, onAssigned func()) (kafkaConsumer, error) {
			fc.onAssigned = onAssigned
			return fc, nil
		},
		publishFn: func(_ context.Context, _ string, events []eventbus.Envelope) error {
			for _, e := range events {
				dlqReasons = append(dlqReasons, e.Headers["dlq_reason"])
			}
			return errors.New("dlq unavailable")
		},
		sleepFn: func(_ context.Context, _ time.Duration) bool { return true },
	}

	err := bus.Subscribe(context.Background(), topic, "g1", func(ctx context.Context, msg eventbus.Message) error {
		handled = append(handled, msg.ID())
		if err := msg.Nack(ctx, errors.New("poison event")); err != nil {
			return err
		}
		return nil
	})
	if err != nil {
		t.Fatalf("Subscribe: %v", err)
	}

	<-pollDone
	if err := bus.Close(context.Background()); err != nil {
		t.Fatalf("Close: %v", err)
	}

	if !reflect.DeepEqual(handled, []string{"nack-1"}) {
		t.Fatalf("handled = %v, want [nack-1]", handled)
	}
	if !reflect.DeepEqual(dlqReasons, []string{"poison event"}) {
		t.Fatalf("dlqReasons = %v, want [poison event]", dlqReasons)
	}
	if got := fc.committedOffsets(); len(got) != 0 {
		t.Fatalf("committed offsets = %v, want none", got)
	}
	rewinds := fc.recordedSetOffsets()
	if len(rewinds) != 1 || rewinds[0][topic][0] != kgo.NewOffset().At(30).EpochOffset() {
		t.Fatalf("rewinds = %+v, want single rewind to offset 30", rewinds)
	}
}

func TestConsumeNackRoutesToDLQAndCommitsOnSuccess(t *testing.T) {
	const topic = "loza.events.raw"
	rec1 := makeEnvelopeRecord(t, topic, 0, 40, "nack-1")
	rec2 := makeEnvelopeRecord(t, topic, 0, 41, "ok-2")

	pollDone := make(chan struct{})
	fc := &fakeKafkaConsumer{
		polls: []kgo.Fetches{
			makeFetches(topic, kgo.FetchPartition{
				Partition: 0,
				Records:   []*kgo.Record{rec1, rec2},
			}),
		},
		pollDone: pollDone,
	}

	var dlqMu sync.Mutex
	var dlqEnvs []eventbus.Envelope
	var handled []string

	bus := &kafkaBus{
		cfg:    eventbus.KafkaConfig{Topic: topic, ConsumerGroup: "g1"},
		dlqCfg: "loza.events.dlq",
		newConsumer: func(_, _ string, onAssigned func()) (kafkaConsumer, error) {
			fc.onAssigned = onAssigned
			return fc, nil
		},
		publishFn: func(_ context.Context, _ string, events []eventbus.Envelope) error {
			dlqMu.Lock()
			dlqEnvs = append(dlqEnvs, events...)
			dlqMu.Unlock()
			return nil
		},
		sleepFn: func(_ context.Context, _ time.Duration) bool { return true },
	}

	err := bus.Subscribe(context.Background(), topic, "g1", func(ctx context.Context, msg eventbus.Message) error {
		handled = append(handled, msg.ID())
		if msg.ID() == "nack-1" {
			return msg.Nack(ctx, errors.New("schema mismatch"))
		}
		return msg.Ack(ctx)
	})
	if err != nil {
		t.Fatalf("Subscribe: %v", err)
	}

	<-pollDone
	if err := bus.Close(context.Background()); err != nil {
		t.Fatalf("Close: %v", err)
	}

	if !reflect.DeepEqual(handled, []string{"nack-1", "ok-2"}) {
		t.Fatalf("handled = %v, want [nack-1 ok-2]", handled)
	}
	dlqMu.Lock()
	if len(dlqEnvs) != 1 || dlqEnvs[0].ID != "nack-1" || dlqEnvs[0].Headers["dlq_reason"] != "schema mismatch" {
		dlqMu.Unlock()
		t.Fatalf("dlqEnvs = %+v, want nack-1 with schema mismatch", dlqEnvs)
	}
	dlqMu.Unlock()

	if got := fc.committedOffsets(); !reflect.DeepEqual(got, []int64{41}) {
		t.Fatalf("committed offsets = %v, want [41] (highest contiguous watermark)", got)
	}
	if fc.commitCalls != 1 {
		t.Fatalf("CommitRecords calls = %d, want 1", fc.commitCalls)
	}
}

func TestConsumeExplicitAckCommitsOnce(t *testing.T) {
	const topic = "loza.events.raw"
	rec1 := makeEnvelopeRecord(t, topic, 0, 50, "ack-1")

	pollDone := make(chan struct{})
	fc := &fakeKafkaConsumer{
		polls: []kgo.Fetches{
			makeFetches(topic, kgo.FetchPartition{
				Partition: 0,
				Records:   []*kgo.Record{rec1},
			}),
		},
		pollDone: pollDone,
	}

	bus := &kafkaBus{
		cfg: eventbus.KafkaConfig{Topic: topic, ConsumerGroup: "g1"},
		newConsumer: func(_, _ string, onAssigned func()) (kafkaConsumer, error) {
			fc.onAssigned = onAssigned
			return fc, nil
		},
	}

	err := bus.Subscribe(context.Background(), topic, "g1", func(ctx context.Context, msg eventbus.Message) error {
		if err := msg.Ack(ctx); err != nil {
			return err
		}
		// Calling Ack a second time must be a no-op.
		return msg.Ack(ctx)
	})
	if err != nil {
		t.Fatalf("Subscribe: %v", err)
	}

	<-pollDone
	if err := bus.Close(context.Background()); err != nil {
		t.Fatalf("Close: %v", err)
	}

	if got := fc.committedOffsets(); !reflect.DeepEqual(got, []int64{50}) {
		t.Fatalf("committed offsets = %v, want exactly one commit [50]", got)
	}
}

func TestConsumeCommitFailureHaltsAndRewinds(t *testing.T) {
	for _, tc := range []struct {
		name        string
		explicitAck bool
	}{
		{name: "explicit_ack_commit_error", explicitAck: true},
		{name: "auto_commit_error", explicitAck: false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			const topic = "loza.events.raw"
			rec1 := makeEnvelopeRecord(t, topic, 0, 60, "m1")
			rec2 := makeEnvelopeRecord(t, topic, 0, 61, "m2")

			pollDone := make(chan struct{})
			fc := &fakeKafkaConsumer{
				polls: []kgo.Fetches{
					makeFetches(topic, kgo.FetchPartition{
						Partition: 0,
						Records:   []*kgo.Record{rec1, rec2},
					}),
				},
				pollDone: pollDone,
				commitErr: func(rec *kgo.Record) error {
					if rec.Offset == 61 {
						return errors.New("broker commit failed")
					}
					return nil
				},
			}

			var dlqCalls atomic.Int32
			var handled []string
			var sleeps []time.Duration

			bus := &kafkaBus{
				cfg:    eventbus.KafkaConfig{Topic: topic, ConsumerGroup: "g1"},
				dlqCfg: "loza.events.dlq",
				newConsumer: func(_, _ string, onAssigned func()) (kafkaConsumer, error) {
					fc.onAssigned = onAssigned
					return fc, nil
				},
				publishFn: func(_ context.Context, _ string, _ []eventbus.Envelope) error {
					dlqCalls.Add(1)
					return nil
				},
				sleepFn: func(_ context.Context, d time.Duration) bool {
					sleeps = append(sleeps, d)
					return true
				},
			}

			err := bus.Subscribe(context.Background(), topic, "g1", func(ctx context.Context, msg eventbus.Message) error {
				handled = append(handled, msg.ID())
				if tc.explicitAck {
					return msg.Ack(ctx)
				}
				return nil
			})
			if err != nil {
				t.Fatalf("Subscribe: %v", err)
			}

			<-pollDone
			if err := bus.Close(context.Background()); err != nil {
				t.Fatalf("Close: %v", err)
			}

			if !reflect.DeepEqual(handled, []string{"m1", "m2"}) {
				t.Fatalf("handled = %v, want [m1 m2]", handled)
			}
			if got := dlqCalls.Load(); got != 0 {
				t.Fatalf("dlqCalls = %d, want 0 (commit error must not DLQ)", got)
			}
			if got := fc.committedOffsets(); len(got) != 0 {
				t.Fatalf("committed offsets = %v, want none", got)
			}
			rewinds := fc.recordedSetOffsets()
			if len(rewinds) != 1 || rewinds[0][topic][0] != kgo.NewOffset().At(60).EpochOffset() {
				t.Fatalf("rewinds = %+v, want single rewind to first uncommitted offset 60", rewinds)
			}
			if len(sleeps) != 1 || sleeps[0] != consumeErrorInitialBackoff {
				t.Fatalf("sleeps = %v, want [%v]", sleeps, consumeErrorInitialBackoff)
			}
		})
	}
}

func TestConsumeFetchErrorsApplyBoundedBackoff(t *testing.T) {
	const topic = "loza.events.raw"
	errFetch := makeFetches(topic, kgo.FetchPartition{
		Partition: 0,
		Err:       errors.New("broker restarting"),
	})
	cleanFetch := makeFetches(topic, kgo.FetchPartition{
		Partition: 0,
		Records:   []*kgo.Record{makeEnvelopeRecord(t, topic, 0, 70, "ok-1")},
	})

	pollDone := make(chan struct{})
	fc := &fakeKafkaConsumer{
		polls: []kgo.Fetches{
			errFetch, // 50ms
			errFetch, // 100ms
			errFetch, // 200ms
			errFetch, // 400ms
			errFetch, // 800ms
			errFetch, // 1600ms
			errFetch, // 2000ms (capped)
			errFetch, // 2000ms (stays capped)
			cleanFetch,
			errFetch, // 50ms (reset after clean fetch)
		},
		pollDone: pollDone,
	}

	var sleepMu sync.Mutex
	var sleeps []time.Duration

	bus := &kafkaBus{
		cfg: eventbus.KafkaConfig{Topic: topic, ConsumerGroup: "g1"},
		newConsumer: func(_, _ string, onAssigned func()) (kafkaConsumer, error) {
			fc.onAssigned = onAssigned
			return fc, nil
		},
		sleepFn: func(_ context.Context, d time.Duration) bool {
			sleepMu.Lock()
			sleeps = append(sleeps, d)
			sleepMu.Unlock()
			return true
		},
	}

	err := bus.Subscribe(context.Background(), topic, "g1", func(_ context.Context, _ eventbus.Message) error {
		return nil
	})
	if err != nil {
		t.Fatalf("Subscribe: %v", err)
	}

	<-pollDone
	if err := bus.Close(context.Background()); err != nil {
		t.Fatalf("Close: %v", err)
	}

	wantSleeps := []time.Duration{
		50 * time.Millisecond,
		100 * time.Millisecond,
		200 * time.Millisecond,
		400 * time.Millisecond,
		800 * time.Millisecond,
		1600 * time.Millisecond,
		2000 * time.Millisecond,
		2000 * time.Millisecond,
		50 * time.Millisecond,
	}
	sleepMu.Lock()
	defer sleepMu.Unlock()
	if !reflect.DeepEqual(sleeps, wantSleeps) {
		t.Fatalf("sleeps = %v, want %v", sleeps, wantSleeps)
	}
	if got := fc.committedOffsets(); !reflect.DeepEqual(got, []int64{70}) {
		t.Fatalf("committed offsets = %v, want [70]", got)
	}
}

func TestCloseWaitsForInFlightHandlerAndDLQBeforeClosingClient(t *testing.T) {
	const topic = "loza.events.raw"
	rec1 := makeEnvelopeRecord(t, topic, 0, 80, "in-flight-1")

	fc := &fakeKafkaConsumer{
		polls: []kgo.Fetches{
			makeFetches(topic, kgo.FetchPartition{
				Partition: 0,
				Records:   []*kgo.Record{rec1},
			}),
		},
	}

	inHandler := make(chan struct{})
	releaseHandler := make(chan struct{})
	var clientClosed atomic.Bool
	var dlqSawClientOpen atomic.Bool

	bus := &kafkaBus{
		cfg:    eventbus.KafkaConfig{Topic: topic, ConsumerGroup: "g1"},
		dlqCfg: "loza.events.dlq",
		newConsumer: func(_, _ string, onAssigned func()) (kafkaConsumer, error) {
			fc.onAssigned = onAssigned
			return fc, nil
		},
		publishFn: func(_ context.Context, _ string, _ []eventbus.Envelope) error {
			dlqSawClientOpen.Store(!clientClosed.Load())
			return nil
		},
		closeClientFn: func() {
			clientClosed.Store(true)
		},
	}

	err := bus.Subscribe(context.Background(), topic, "g1", func(_ context.Context, _ eventbus.Message) error {
		close(inHandler)
		<-releaseHandler
		return errors.New("processing failed")
	})
	if err != nil {
		t.Fatalf("Subscribe: %v", err)
	}

	<-inHandler

	closeDone := make(chan error, 1)
	go func() {
		closeDone <- bus.Close(context.Background())
	}()

	// Wait until Close sets closing state, then verify new Subscribe/Publish fail
	// and producer client is still open while handler is in-flight.
	deadline := time.Now().Add(2 * time.Second)
	for !bus.closing.Load() {
		if time.Now().After(deadline) {
			t.Fatal("timed out waiting for bus.closing")
		}
		time.Sleep(time.Millisecond)
	}
	if err := bus.Subscribe(context.Background(), topic, "g1", func(_ context.Context, _ eventbus.Message) error {
		return nil
	}); !errors.Is(err, eventbus.ErrBusClosed) {
		t.Fatalf("Subscribe during Close = %v, want ErrBusClosed", err)
	}
	if err := bus.Publish(context.Background(), topic, nil); !errors.Is(err, eventbus.ErrBusClosed) {
		t.Fatalf("Publish during Close = %v, want ErrBusClosed", err)
	}
	if clientClosed.Load() {
		t.Fatal("producer client closed before in-flight consumer exited")
	}

	close(releaseHandler)

	select {
	case err := <-closeDone:
		if err != nil {
			t.Fatalf("Close: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for Close")
	}

	if !dlqSawClientOpen.Load() {
		t.Fatal("in-flight DLQ publish did not observe producer client still open")
	}
	if !clientClosed.Load() {
		t.Fatal("producer client was not closed after consumers exited")
	}
	if !fc.closed.Load() {
		t.Fatal("consumer client was not closed")
	}
}

func TestSubscribeCloseConcurrencyNoLeaks(t *testing.T) {
	const workers = 16
	var mu sync.Mutex
	var created []*fakeKafkaConsumer

	bus := &kafkaBus{
		cfg: eventbus.KafkaConfig{Topic: "loza.events.raw", ConsumerGroup: "g1"},
		newConsumer: func(_, _ string, onAssigned func()) (kafkaConsumer, error) {
			fc := &fakeKafkaConsumer{onAssigned: onAssigned}
			mu.Lock()
			created = append(created, fc)
			mu.Unlock()
			return fc, nil
		},
		closeClientFn: func() {},
	}

	start := make(chan struct{})
	var wg sync.WaitGroup
	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			_ = bus.Subscribe(context.Background(), "loza.events.raw", "g1", func(_ context.Context, _ eventbus.Message) error {
				return nil
			})
		}()
	}

	wg.Add(1)
	go func() {
		defer wg.Done()
		<-start
		_ = bus.Close(context.Background())
	}()

	close(start)
	wg.Wait()

	// Ensure Close completed even if it raced with Subscribe.
	if err := bus.Close(context.Background()); err != nil {
		t.Fatalf("final Close: %v", err)
	}

	mu.Lock()
	defer mu.Unlock()
	for i, fc := range created {
		if !fc.closed.Load() {
			t.Errorf("consumer %d was leaked (Close never called)", i)
		}
	}
}

type fakeKafkaAdmin struct {
	gotPartitions        int32
	gotReplicationFactor int16
	gotTopics            []string
	resps                kadm.CreateTopicResponses
	err                  error
}

func (a *fakeKafkaAdmin) CreateTopics(_ context.Context, partitions int32, replicationFactor int16, _ map[string]*string, topics ...string) (kadm.CreateTopicResponses, error) {
	a.gotPartitions = partitions
	a.gotReplicationFactor = replicationFactor
	a.gotTopics = append([]string(nil), topics...)
	return a.resps, a.err
}

func TestEnsureTopicsUsesConfiguredPartitionsAndReplication(t *testing.T) {
	adm := &fakeKafkaAdmin{}
	kc := eventbus.KafkaConfig{
		Topic:             "loza.events.raw",
		Partitions:        6,
		ReplicationFactor: 3,
	}
	if err := ensureTopics(context.Background(), adm, kc, "loza.events.raw", "loza.events.dlq"); err != nil {
		t.Fatalf("ensureTopics: %v", err)
	}
	if adm.gotPartitions != 6 {
		t.Fatalf("partitions = %d, want 6", adm.gotPartitions)
	}
	if adm.gotReplicationFactor != 3 {
		t.Fatalf("replicationFactor = %d, want 3", adm.gotReplicationFactor)
	}
	if !reflect.DeepEqual(adm.gotTopics, []string{"loza.events.raw", "loza.events.dlq"}) {
		t.Fatalf("topics = %v, want [loza.events.raw loza.events.dlq]", adm.gotTopics)
	}

	// Default values when unset.
	admDefault := &fakeKafkaAdmin{}
	if err := ensureTopics(context.Background(), admDefault, eventbus.KafkaConfig{}, "loza.events.raw"); err != nil {
		t.Fatalf("ensureTopics default: %v", err)
	}
	if admDefault.gotPartitions != 1 || admDefault.gotReplicationFactor != 1 {
		t.Fatalf("defaults = (%d, %d), want (1, 1)", admDefault.gotPartitions, admDefault.gotReplicationFactor)
	}
}

func TestConsumePartialFailureCommitsContiguousWatermarkAndRewinds(t *testing.T) {
	const topic = "loza.events.raw"
	p0r10 := makeEnvelopeRecord(t, topic, 0, 10, "p0-10")
	p0r11 := makeEnvelopeRecord(t, topic, 0, 11, "p0-11")
	p0r12 := makeEnvelopeRecord(t, topic, 0, 12, "p0-12")
	p1r5 := makeEnvelopeRecord(t, topic, 1, 5, "p1-5")
	p1r6 := makeEnvelopeRecord(t, topic, 1, 6, "p1-6")

	pollDone := make(chan struct{})
	fc := &fakeKafkaConsumer{
		polls: []kgo.Fetches{
			makeFetches(
				topic,
				kgo.FetchPartition{Partition: 0, Records: []*kgo.Record{p0r10, p0r11, p0r12}},
				kgo.FetchPartition{Partition: 1, Records: []*kgo.Record{p1r5, p1r6}},
			),
		},
		pollDone: pollDone,
	}

	var mu sync.Mutex
	var handled []string
	bus := &kafkaBus{
		cfg:    eventbus.KafkaConfig{Topic: topic, ConsumerGroup: "g1"},
		dlqCfg: "loza.events.dlq",
		newConsumer: func(_, _ string, onAssigned func()) (kafkaConsumer, error) {
			fc.onAssigned = onAssigned
			return fc, nil
		},
		publishFn: func(_ context.Context, _ string, _ []eventbus.Envelope) error {
			return errors.New("dlq unavailable")
		},
		sleepFn: func(_ context.Context, _ time.Duration) bool { return true },
	}

	if err := bus.Subscribe(context.Background(), topic, "g1", func(_ context.Context, msg eventbus.Message) error {
		mu.Lock()
		handled = append(handled, msg.ID())
		mu.Unlock()
		if msg.ID() == "p0-11" {
			return errors.New("transient failure")
		}
		return nil
	}); err != nil {
		t.Fatalf("Subscribe: %v", err)
	}

	<-pollDone
	if err := bus.Close(context.Background()); err != nil {
		t.Fatalf("Close: %v", err)
	}

	mu.Lock()
	gotHandled := append([]string(nil), handled...)
	mu.Unlock()
	if !reflect.DeepEqual(gotHandled, []string{"p0-10", "p0-11", "p1-5", "p1-6"}) {
		t.Fatalf("handled = %v, want [p0-10 p0-11 p1-5 p1-6] (p0-12 must not run)", gotHandled)
	}

	// Exactly one CommitRecords call with highest contiguous offset per partition: p0@10 and p1@6.
	if fc.commitCalls != 1 {
		t.Fatalf("CommitRecords calls = %d, want 1", fc.commitCalls)
	}
	if got := fc.committedOffsets(); !reflect.DeepEqual(got, []int64{10, 6}) {
		t.Fatalf("committed offsets = %v, want [10 6]", got)
	}

	rewinds := fc.recordedSetOffsets()
	if len(rewinds) != 1 {
		t.Fatalf("SetOffsets calls = %d, want 1", len(rewinds))
	}
	if got := rewinds[0][topic][0]; got != kgo.NewOffset().At(11).EpochOffset() {
		t.Fatalf("p0 rewind = %+v, want offset 11", got)
	}
	if _, exists := rewinds[0][topic][1]; exists {
		t.Fatalf("p1 should not be rewound: %+v", rewinds[0][topic])
	}
}

func TestKafkaAckBatchCoalescesWatermarks(t *testing.T) {
	fc := &fakeKafkaConsumer{}
	bus := &kafkaBus{}
	msgs := []eventbus.Message{
		&message{consumer: fc, rec: &kgo.Record{Topic: "events", Partition: 0, Offset: 1}},
		&message{consumer: fc, rec: &kgo.Record{Topic: "events", Partition: 0, Offset: 2}},
		&message{consumer: fc, rec: &kgo.Record{Topic: "events", Partition: 0, Offset: 3}},
		&message{consumer: fc, rec: &kgo.Record{Topic: "events", Partition: 1, Offset: 7}},
		&message{consumer: fc, rec: &kgo.Record{Topic: "events", Partition: 1, Offset: 8}},
	}
	if err := bus.AckBatch(context.Background(), msgs); err != nil {
		t.Fatalf("AckBatch: %v", err)
	}
	if fc.commitCalls != 1 {
		t.Fatalf("CommitRecords calls = %d, want 1", fc.commitCalls)
	}
	if got := fc.committedOffsets(); !reflect.DeepEqual(got, []int64{3, 8}) {
		t.Fatalf("committed offsets = %v, want [3 8]", got)
	}
}

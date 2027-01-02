package memory

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/astraive/loza/collector/internal/eventbus"
)

func TestBusContract(t *testing.T) {
	bus, err := New(context.Background(), eventbus.Config{
		Type:   "memory",
		Topic:  "test",
		Memory: eventbus.MemoryConfig{BufferSize: 100},
	})
	if err != nil {
		t.Fatalf("new bus: %v", err)
	}
	defer bus.Close(context.Background())

	var received atomic.Int32
	handler := func(_ context.Context, msg eventbus.Message) error {
		received.Add(1)
		return msg.Ack(context.Background())
	}

	ctx := context.Background()
	if err := bus.Subscribe(ctx, "test-topic", "group-1", handler); err != nil {
		t.Fatalf("subscribe: %v", err)
	}

	envelopes := []eventbus.Envelope{
		{ID: "1", Event: "test.event", Timestamp: time.Now(), Body: []byte(`{"a":1}`)},
		{ID: "2", Event: "test.event", Timestamp: time.Now(), Body: []byte(`{"a":2}`)},
		{ID: "3", Event: "test.event", Timestamp: time.Now(), Body: []byte(`{"a":3}`)},
	}

	if err := bus.Publish(ctx, "test-topic", envelopes); err != nil {
		t.Fatalf("publish: %v", err)
	}

	time.Sleep(200 * time.Millisecond)

	if got := received.Load(); got != 3 {
		t.Fatalf("expected 3 messages, got %d", got)
	}
}

func TestPublishNoSubscribers(t *testing.T) {
	bus, err := New(context.Background(), eventbus.Config{})
	if err != nil {
		t.Fatalf("new bus: %v", err)
	}
	defer bus.Close(context.Background())

	if err := bus.Publish(context.Background(), "no-topic", []eventbus.Envelope{
		{ID: "1", Event: "test", Timestamp: time.Now(), Body: []byte(`{}`)},
	}); err != nil {
		t.Fatalf("publish to empty topic should not error: %v", err)
	}
}

func TestHealth(t *testing.T) {
	bus, err := New(context.Background(), eventbus.Config{})
	if err != nil {
		t.Fatalf("new bus: %v", err)
	}

	h := bus.Health(context.Background())
	if !h.OK {
		t.Fatal("expected healthy bus")
	}

	bus.Close(context.Background())
	h = bus.Health(context.Background())
	if h.OK {
		t.Fatal("expected unhealthy after close")
	}
}

func TestDLQ(t *testing.T) {
	bus, err := New(context.Background(), eventbus.Config{
		DLQTopic: "dlq",
	})
	if err != nil {
		t.Fatalf("new bus: %v", err)
	}
	defer bus.Close(context.Background())

	memBus := bus.(*Bus)
	env := eventbus.Envelope{ID: "dlq-1", Event: "failed", Timestamp: time.Now(), Body: []byte(`{}`), Headers: map[string]string{}}
	if err := memBus.PublishDLQ(context.Background(), env, fmt.Errorf("test error")); err != nil {
		t.Fatalf("publish dlq: %v", err)
	}

	msgs := memBus.DLQMessages()
	if len(msgs) != 1 {
		t.Fatalf("expected 1 DLQ message, got %d", len(msgs))
	}
	if msgs[0].ID != "dlq-1" {
		t.Fatalf("expected DLQ message ID dlq-1, got %s", msgs[0].ID)
	}
}

func TestPublishDLQNilReason(t *testing.T) {
	bus, err := New(context.Background(), eventbus.Config{
		DLQTopic: "dlq",
	})
	if err != nil {
		t.Fatalf("new bus: %v", err)
	}
	defer bus.Close(context.Background())

	memBus := bus.(*Bus)
	env := eventbus.Envelope{ID: "dlq-nil", Event: "failed", Timestamp: time.Now(), Body: []byte(`{}`)}

	// A nil reason must not panic (the error parameter is nilable).
	if err := memBus.PublishDLQ(context.Background(), env, nil); err != nil {
		t.Fatalf("publish dlq with nil reason: %v", err)
	}

	msgs := memBus.DLQMessages()
	if len(msgs) != 1 {
		t.Fatalf("expected 1 DLQ message, got %d", len(msgs))
	}
	if got := msgs[0].Headers["dlq_reason"]; got != eventbus.DLQReasonUnknown {
		t.Fatalf("expected default dlq_reason %q, got %q", eventbus.DLQReasonUnknown, got)
	}
}

func TestPublishAfterClose(t *testing.T) {
	bus, err := New(context.Background(), eventbus.Config{})
	if err != nil {
		t.Fatalf("new bus: %v", err)
	}
	bus.Close(context.Background())

	err = bus.Publish(context.Background(), "t", []eventbus.Envelope{{ID: "x"}})
	if err != eventbus.ErrBusClosed {
		t.Errorf("expected ErrBusClosed, got %v", err)
	}
}

func TestSubscribeAfterClose(t *testing.T) {
	bus, err := New(context.Background(), eventbus.Config{})
	if err != nil {
		t.Fatalf("new bus: %v", err)
	}
	bus.Close(context.Background())

	handler := func(_ context.Context, _ eventbus.Message) error { return nil }
	err = bus.Subscribe(context.Background(), "t", "g", handler)
	if err != eventbus.ErrBusClosed {
		t.Errorf("expected ErrBusClosed, got %v", err)
	}
}

// waitForDLQ polls the in-process DLQ until it holds want messages.
func waitForDLQ(t *testing.T, bus *Bus, want int) []eventbus.Envelope {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if msgs := bus.DLQMessages(); len(msgs) >= want {
			return msgs
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for %d DLQ messages, got %d", want, len(bus.DLQMessages()))
	return nil
}

// TestNackTriggersRetryThenDLQ reproduces the reported defect: Nack used to
// be an unconditional no-op, so a nacked message was silently treated as a
// success. It must now be retried and eventually dead-lettered.
func TestNackTriggersRetryThenDLQ(t *testing.T) {
	bus, err := New(context.Background(), eventbus.Config{
		Memory: eventbus.MemoryConfig{BufferSize: 10, MaxRetries: 2},
	})
	if err != nil {
		t.Fatalf("new bus: %v", err)
	}
	defer bus.Close(context.Background())

	ctx := context.Background()
	reason := errors.New("consumer rejected event")
	var calls atomic.Int32
	handler := func(_ context.Context, msg eventbus.Message) error {
		calls.Add(1)
		return msg.Nack(ctx, reason)
	}
	if err := bus.Subscribe(ctx, "nack-topic", "group", handler); err != nil {
		t.Fatalf("subscribe: %v", err)
	}
	if err := bus.Publish(ctx, "nack-topic", []eventbus.Envelope{
		{ID: "nack-1", Event: "test.event", Timestamp: time.Now(), Body: []byte(`{}`)},
	}); err != nil {
		t.Fatalf("publish: %v", err)
	}

	msgs := waitForDLQ(t, bus.(*Bus), 1)
	if got := calls.Load(); got != 3 {
		t.Fatalf("expected 3 delivery attempts (initial + 2 retries), got %d", got)
	}
	if len(msgs) != 1 {
		t.Fatalf("expected 1 DLQ message, got %d", len(msgs))
	}
	if got := msgs[0].Headers["dlq_reason"]; got != reason.Error() {
		t.Errorf("expected dlq_reason %q, got %q", reason.Error(), got)
	}
	if msgs[0].Attempts != 3 {
		t.Errorf("expected 3 recorded attempts, got %d", msgs[0].Attempts)
	}
}

// TestHandlerErrorRetries covers the equivalent failure path where the
// handler reports failure via its return error instead of calling Nack.
func TestHandlerErrorRetries(t *testing.T) {
	bus, err := New(context.Background(), eventbus.Config{
		Memory: eventbus.MemoryConfig{BufferSize: 10, MaxRetries: 1},
	})
	if err != nil {
		t.Fatalf("new bus: %v", err)
	}
	defer bus.Close(context.Background())

	ctx := context.Background()
	reason := errors.New("handler failed")
	var calls atomic.Int32
	handler := func(_ context.Context, _ eventbus.Message) error {
		calls.Add(1)
		return reason
	}
	if err := bus.Subscribe(ctx, "err-topic", "group", handler); err != nil {
		t.Fatalf("subscribe: %v", err)
	}
	if err := bus.Publish(ctx, "err-topic", []eventbus.Envelope{
		{ID: "err-1", Event: "test.event", Timestamp: time.Now(), Body: []byte(`{}`)},
	}); err != nil {
		t.Fatalf("publish: %v", err)
	}

	msgs := waitForDLQ(t, bus.(*Bus), 1)
	if got := calls.Load(); got != 2 {
		t.Fatalf("expected 2 delivery attempts, got %d", got)
	}
	if got := msgs[0].Headers["dlq_reason"]; got != reason.Error() {
		t.Errorf("expected dlq_reason %q, got %q", reason.Error(), got)
	}
}

// TestNackWithoutReasonDeadLetters checks that a bare Nack (no error) is not
// mistaken for success and records a meaningful DLQ reason.
func TestNackWithoutReasonDeadLetters(t *testing.T) {
	bus, err := New(context.Background(), eventbus.Config{
		Memory: eventbus.MemoryConfig{BufferSize: 10},
	})
	if err != nil {
		t.Fatalf("new bus: %v", err)
	}
	defer bus.Close(context.Background())

	ctx := context.Background()
	handler := func(_ context.Context, msg eventbus.Message) error {
		if err := msg.Ack(ctx); err != nil {
			return err
		}
		// Nack takes precedence over the earlier Ack.
		return msg.Nack(ctx, nil)
	}
	if err := bus.Subscribe(ctx, "bare-nack-topic", "group", handler); err != nil {
		t.Fatalf("subscribe: %v", err)
	}
	if err := bus.Publish(ctx, "bare-nack-topic", []eventbus.Envelope{
		{ID: "bare-nack-1", Event: "test.event", Timestamp: time.Now(), Body: []byte(`{}`)},
	}); err != nil {
		t.Fatalf("publish: %v", err)
	}

	msgs := waitForDLQ(t, bus.(*Bus), 1)
	if got := msgs[0].Headers["dlq_reason"]; got != errNack.Error() {
		t.Errorf("expected dlq_reason %q, got %q", errNack.Error(), got)
	}
}

// TestAckPreventsRetry verifies that an explicitly acked, successful handler
// is not redelivered, even when a retry budget is configured.
func TestAckPreventsRetry(t *testing.T) {
	bus, err := New(context.Background(), eventbus.Config{
		Memory: eventbus.MemoryConfig{BufferSize: 10, MaxRetries: 2},
	})
	if err != nil {
		t.Fatalf("new bus: %v", err)
	}
	defer bus.Close(context.Background())

	ctx := context.Background()
	var calls atomic.Int32
	handler := func(_ context.Context, msg eventbus.Message) error {
		calls.Add(1)
		return msg.Ack(ctx)
	}
	if err := bus.Subscribe(ctx, "ack-topic", "group", handler); err != nil {
		t.Fatalf("subscribe: %v", err)
	}
	if err := bus.Publish(ctx, "ack-topic", []eventbus.Envelope{
		{ID: "ack-1", Event: "test.event", Timestamp: time.Now(), Body: []byte(`{}`)},
	}); err != nil {
		t.Fatalf("publish: %v", err)
	}

	// Give any accidental redelivery time to surface.
	time.Sleep(100 * time.Millisecond)
	if got := calls.Load(); got != 1 {
		t.Fatalf("expected 1 delivery attempt for an acked message, got %d", got)
	}
	if got := len(bus.(*Bus).DLQMessages()); got != 0 {
		t.Fatalf("acked message must not reach the DLQ, got %d messages", got)
	}
}

// TestHandlersDoNotShareHeaders reproduces MASS-0178: the same envelope is
// delivered to every handler, and on failure dlq_reason was written into the
// shared Headers map. Each failing handler must keep its own reason, and the
// original publisher's Headers/Body must not be mutated.
func TestHandlersDoNotShareHeaders(t *testing.T) {
	bus, err := New(context.Background(), eventbus.Config{})
	if err != nil {
		t.Fatalf("new bus: %v", err)
	}
	defer bus.Close(context.Background())

	memBus := bus.(*Bus)
	ctx := context.Background()

	sharedHeaders := map[string]string{"trace": "abc"}
	originalBody := []byte(`{"n":1}`)
	env := eventbus.Envelope{
		ID: "shared", Event: "test.event",
		Headers: sharedHeaders, Body: originalBody,
	}

	done := make(chan struct{}, 2)
	if err := memBus.Subscribe(ctx, "shared-topic", "g1", func(_ context.Context, msg eventbus.Message) error {
		defer func() { done <- struct{}{} }()
		e := msg.Envelope()
		e.Headers["handler"] = "one"
		e.Body[0] = 'X'
		return errors.New("reason-one")
	}); err != nil {
		t.Fatalf("subscribe g1: %v", err)
	}
	if err := memBus.Subscribe(ctx, "shared-topic", "g2", func(_ context.Context, msg eventbus.Message) error {
		defer func() { done <- struct{}{} }()
		e := msg.Envelope()
		e.Headers["handler"] = "two"
		return errors.New("reason-two")
	}); err != nil {
		t.Fatalf("subscribe g2: %v", err)
	}

	if err := memBus.Publish(ctx, "shared-topic", []eventbus.Envelope{env}); err != nil {
		t.Fatalf("publish: %v", err)
	}
	for i := 0; i < 2; i++ {
		select {
		case <-done:
		case <-time.After(2 * time.Second):
			t.Fatal("timed out waiting for handlers")
		}
	}

	msgs := waitForDLQ(t, memBus, 2)
	if len(msgs) != 2 {
		t.Fatalf("expected 2 DLQ messages, got %d", len(msgs))
	}
	reasons := map[string]bool{}
	for _, m := range msgs {
		reasons[m.Headers["dlq_reason"]] = true
	}
	if !reasons["reason-one"] || !reasons["reason-two"] {
		t.Fatalf("each handler must keep its own dlq_reason, got %v", reasons)
	}

	if _, ok := sharedHeaders["dlq_reason"]; ok {
		t.Fatal("publisher Headers was mutated with dlq_reason")
	}
	if _, ok := sharedHeaders["handler"]; ok {
		t.Fatal("publisher Headers was mutated by a handler")
	}
	if originalBody[0] != '{' {
		t.Fatalf("publisher Body was mutated by a handler: %q", originalBody)
	}
}

// TestPublishDLQDoesNotShareMaps verifies the adjacent PublishDLQ/DLQMessages
// paths also break aliasing with the caller's envelope.
func TestPublishDLQDoesNotShareMaps(t *testing.T) {
	bus, err := New(context.Background(), eventbus.Config{})
	if err != nil {
		t.Fatalf("new bus: %v", err)
	}
	defer bus.Close(context.Background())

	memBus := bus.(*Bus)
	headers := map[string]string{"k": "v"}
	body := []byte("body")
	env := eventbus.Envelope{ID: "dlq-copy", Event: "failed", Headers: headers, Body: body}

	if err := memBus.PublishDLQ(context.Background(), env, errors.New("boom")); err != nil {
		t.Fatalf("publish dlq: %v", err)
	}
	if _, ok := headers["dlq_reason"]; ok {
		t.Fatal("PublishDLQ mutated the caller's Headers map")
	}

	msgs := memBus.DLQMessages()
	if len(msgs) != 1 || msgs[0].Headers["dlq_reason"] != "boom" {
		t.Fatalf("unexpected DLQ entry: %+v", msgs)
	}
	// Mutating a returned copy must not alter stored DLQ state.
	msgs[0].Headers["dlq_reason"] = "tampered"
	msgs[0].Body[0] = 'X'
	again := memBus.DLQMessages()
	if again[0].Headers["dlq_reason"] != "boom" || again[0].Body[0] != 'b' {
		t.Fatalf("DLQMessages returned aliased data: %+v", again[0])
	}
	if body[0] != 'b' {
		t.Fatalf("PublishDLQ/caller Body was mutated: %q", body)
	}
}

func TestConcurrentPublishersAndMultiHandlerFanoutRace(t *testing.T) {
	bus, err := New(context.Background(), eventbus.Config{
		Memory: eventbus.MemoryConfig{BufferSize: 2048},
	})
	if err != nil {
		t.Fatalf("new bus: %v", err)
	}
	defer bus.Close(context.Background())

	const (
		publishers  = 8
		perPub      = 50
		handlers    = 3
		totalEvents = publishers * perPub
	)

	var wg sync.WaitGroup
	wg.Add(totalEvents * handlers)

	ctx := context.Background()
	for h := 0; h < handlers; h++ {
		group := fmt.Sprintf("group-%d", h)
		handlerID := h
		if err := bus.Subscribe(ctx, "concurrent-topic", group, func(_ context.Context, msg eventbus.Message) error {
			defer wg.Done()
			env := msg.Envelope()
			// Mutate Headers and Body to verify strict isolation under -race.
			env.Headers["handler"] = fmt.Sprintf("h-%d", handlerID)
			if len(env.Body) > 0 {
				env.Body[0] = byte('A' + handlerID)
			}
			return msg.Ack(ctx)
		}); err != nil {
			t.Fatalf("subscribe %s: %v", group, err)
		}
	}

	var pubWG sync.WaitGroup
	for p := 0; p < publishers; p++ {
		pubWG.Add(1)
		go func(pubID int) {
			defer pubWG.Done()
			for i := 0; i < perPub; i++ {
				env := eventbus.Envelope{
					ID:        fmt.Sprintf("p%d-%d", pubID, i),
					Event:     "concurrent.event",
					Timestamp: time.Now(),
					Headers:   map[string]string{"pub": fmt.Sprintf("%d", pubID)},
					Body:      []byte(`{"ok":true}`),
				}
				if err := bus.Publish(ctx, "concurrent-topic", []eventbus.Envelope{env}); err != nil {
					t.Errorf("publish failed: %v", err)
					return
				}
			}
		}(p)
	}
	pubWG.Wait()

	done := make(chan struct{})
	go func() {
		wg.Wait()
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for concurrent fanout deliveries")
	}
}

func TestConcurrentPublishAndCloseRace(t *testing.T) {
	const (
		iterations = 25
		publishers = 8
	)

	for iter := 0; iter < iterations; iter++ {
		bus, err := New(context.Background(), eventbus.Config{
			Memory: eventbus.MemoryConfig{BufferSize: 128},
		})
		if err != nil {
			t.Fatalf("new bus: %v", err)
		}

		ctx := context.Background()
		if err := bus.Subscribe(ctx, "existing-topic", "g1", func(_ context.Context, _ eventbus.Message) error {
			return nil
		}); err != nil {
			t.Fatalf("subscribe: %v", err)
		}

		start := make(chan struct{})
		var wg sync.WaitGroup
		for p := 0; p < publishers; p++ {
			wg.Add(1)
			go func(pubID int) {
				defer wg.Done()
				<-start
				for i := 0; i < 20; i++ {
					topic := "existing-topic"
					if i%2 == 1 {
						topic = fmt.Sprintf("dynamic-topic-%d-%d", pubID, i)
					}
					err := bus.Publish(ctx, topic, []eventbus.Envelope{
						{
							ID:        fmt.Sprintf("iter-%d-p-%d-%d", iter, pubID, i),
							Event:     "race.event",
							Timestamp: time.Now(),
							Headers:   map[string]string{"k": "v"},
							Body:      []byte(`{}`),
						},
					})
					if err != nil && !errors.Is(err, eventbus.ErrBusClosed) {
						t.Errorf("unexpected Publish error: %v", err)
						return
					}
				}
			}(p)
		}

		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			if err := bus.Close(context.Background()); err != nil {
				t.Errorf("Close returned error: %v", err)
			}
		}()

		close(start)
		wg.Wait()
	}
}

func TestSubscribeContextPropagation(t *testing.T) {
	t.Run("caller context cancellation reaches handler", func(t *testing.T) {
		bus, err := New(context.Background(), eventbus.Config{
			Memory: eventbus.MemoryConfig{BufferSize: 16},
		})
		if err != nil {
			t.Fatalf("new bus: %v", err)
		}
		defer bus.Close(context.Background())

		subCtx, subCancel := context.WithCancel(context.Background())
		defer subCancel()

		started := make(chan struct{})
		canceled := make(chan struct{})
		if err := bus.Subscribe(subCtx, "ctx-topic", "g1", func(ctx context.Context, _ eventbus.Message) error {
			close(started)
			<-ctx.Done()
			close(canceled)
			return nil
		}); err != nil {
			t.Fatalf("subscribe: %v", err)
		}

		if err := bus.Publish(context.Background(), "ctx-topic", []eventbus.Envelope{{ID: "1"}}); err != nil {
			t.Fatalf("publish: %v", err)
		}

		select {
		case <-started:
		case <-time.After(2 * time.Second):
			t.Fatal("handler did not start")
		}

		subCancel()

		select {
		case <-canceled:
		case <-time.After(2 * time.Second):
			t.Fatal("handler context was not canceled when Subscribe context was canceled")
		}
	})

	t.Run("bus Close cancels handler context", func(t *testing.T) {
		bus, err := New(context.Background(), eventbus.Config{
			Memory: eventbus.MemoryConfig{BufferSize: 16},
		})
		if err != nil {
			t.Fatalf("new bus: %v", err)
		}

		started := make(chan struct{})
		canceled := make(chan struct{})
		if err := bus.Subscribe(context.Background(), "close-ctx-topic", "g1", func(ctx context.Context, _ eventbus.Message) error {
			close(started)
			<-ctx.Done()
			close(canceled)
			return errors.New("canceled during close")
		}); err != nil {
			t.Fatalf("subscribe: %v", err)
		}

		if err := bus.Publish(context.Background(), "close-ctx-topic", []eventbus.Envelope{{ID: "1"}}); err != nil {
			t.Fatalf("publish: %v", err)
		}

		select {
		case <-started:
		case <-time.After(2 * time.Second):
			t.Fatal("handler did not start")
		}

		closeCtx, closeCancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer closeCancel()
		if err := bus.Close(closeCtx); err != nil {
			t.Fatalf("Close: %v", err)
		}

		select {
		case <-canceled:
		case <-time.After(time.Second):
			t.Fatal("handler context was not canceled by Close")
		}

		// Handler returned an error during Close; handleFailure must not deadlock
		// and should record the envelope in the DLQ.
		msgs := bus.(*Bus).DLQMessages()
		if len(msgs) != 1 {
			t.Fatalf("expected 1 DLQ message after failure during Close, got %d", len(msgs))
		}
	})
}

func TestCloseWaitsForActiveHandlersAndRespectsTimeout(t *testing.T) {
	t.Run("waits for active handler to finish", func(t *testing.T) {
		bus, err := New(context.Background(), eventbus.Config{
			Memory: eventbus.MemoryConfig{BufferSize: 16},
		})
		if err != nil {
			t.Fatalf("new bus: %v", err)
		}

		started := make(chan struct{})
		release := make(chan struct{})
		var finished atomic.Bool
		if err := bus.Subscribe(context.Background(), "drain-topic", "g1", func(_ context.Context, _ eventbus.Message) error {
			close(started)
			<-release
			finished.Store(true)
			return nil
		}); err != nil {
			t.Fatalf("subscribe: %v", err)
		}

		if err := bus.Publish(context.Background(), "drain-topic", []eventbus.Envelope{{ID: "1"}}); err != nil {
			t.Fatalf("publish: %v", err)
		}

		select {
		case <-started:
		case <-time.After(2 * time.Second):
			t.Fatal("handler did not start")
		}

		closeDone := make(chan error, 1)
		go func() {
			closeCtx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
			defer cancel()
			closeDone <- bus.Close(closeCtx)
		}()

		select {
		case err := <-closeDone:
			t.Fatalf("Close returned early before active handler finished: %v", err)
		case <-time.After(40 * time.Millisecond):
		}

		close(release)

		select {
		case err := <-closeDone:
			if err != nil {
				t.Fatalf("Close returned error: %v", err)
			}
		case <-time.After(2 * time.Second):
			t.Fatal("Close did not return after handler finished")
		}

		if !finished.Load() {
			t.Fatal("expected handler to finish before Close returned")
		}
	})

	t.Run("returns ctx error on timeout", func(t *testing.T) {
		bus, err := New(context.Background(), eventbus.Config{
			Memory: eventbus.MemoryConfig{BufferSize: 16},
		})
		if err != nil {
			t.Fatalf("new bus: %v", err)
		}

		started := make(chan struct{})
		release := make(chan struct{})
		defer close(release)

		if err := bus.Subscribe(context.Background(), "timeout-topic", "g1", func(_ context.Context, _ eventbus.Message) error {
			close(started)
			<-release
			return nil
		}); err != nil {
			t.Fatalf("subscribe: %v", err)
		}

		if err := bus.Publish(context.Background(), "timeout-topic", []eventbus.Envelope{{ID: "1"}}); err != nil {
			t.Fatalf("publish: %v", err)
		}

		select {
		case <-started:
		case <-time.After(2 * time.Second):
			t.Fatal("handler did not start")
		}

		closeCtx, cancel := context.WithTimeout(context.Background(), 30*time.Millisecond)
		defer cancel()
		err = bus.Close(closeCtx)
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("Close() error = %v, want %v", err, context.DeadlineExceeded)
		}
	})
}

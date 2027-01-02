package core

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"sync"
	"testing"
)

// TestApplyDuplicateFieldPolicyNilAndEmpty guards the early-return behavior
// that must be preserved when the empty-attrs check moves under the mutex.
func TestApplyDuplicateFieldPolicyNilAndEmpty(t *testing.T) {
	if err := applyDuplicateFieldPolicy(nil, ErrorOnDuplicate); err != nil {
		t.Fatalf("nil event: %v", err)
	}
	if err := applyDuplicateFieldPolicy(&Event{}, ErrorOnDuplicate); err != nil {
		t.Fatalf("empty event: %v", err)
	}
}

// TestApplyDuplicateFieldPolicyConcurrentAttrs exercises applyDuplicateFieldPolicy
// against AddAttrs, which mutates ev.Attrs under the event mutex. Under -race this
// reproduces the data race caused by reading the ev.Attrs slice header before
// acquiring ev.mu; after the fix every access is made under the lock.
func TestApplyDuplicateFieldPolicyConcurrentAttrs(t *testing.T) {
	ev := &Event{}

	const (
		writers = 4
		readers = 4
		iters   = 250
	)

	start := make(chan struct{})
	var wg sync.WaitGroup

	for i := 0; i < writers; i++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			<-start
			for j := 0; j < iters; j++ {
				attrs := []Attr{{Key: fmt.Sprintf("custom.%d.%d", id, j), Value: j}}
				if err := ev.AddAttrs(attrs); err != nil {
					t.Errorf("AddAttrs: %v", err)
					return
				}
			}
		}(i)
	}

	for i := 0; i < readers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			for j := 0; j < iters; j++ {
				if err := applyDuplicateFieldPolicy(ev, CanonicalWins); err != nil {
					t.Errorf("applyDuplicateFieldPolicy: %v", err)
					return
				}
			}
		}()
	}

	close(start)
	wg.Wait()
}

// TestKeepBothUnderAttrsSingleAttrsObject verifies that a custom attr colliding
// with a canonical field is emitted under a single top-level "attrs" object.
// Regression test for MASS-0419: the policy used to rewrite the key to
// "attrs.<key>", which the dot-expanding encoder nested a second time, producing
// "attrs":{"attrs":{"<key>":...}}.
func TestKeepBothUnderAttrsSingleAttrsObject(t *testing.T) {
	sink, store := MemorySink()
	cfg := Test()
	cfg.Service = "canonical-service"
	cfg.DuplicateFieldPolicy = KeepBoth
	cfg.Sinks = []Sink{sink}

	l, err := New(cfg)
	if err != nil {
		t.Fatalf("new logger: %v", err)
	}

	ctx := l.StartEvent(context.Background(), Params{
		Event:   "checkout.request",
		Service: "canonical-service",
	})
	if err := l.Enrich(ctx, String("service", "attr-service")); err != nil {
		t.Fatalf("enrich: %v", err)
	}
	if err := l.Finish(ctx, "success"); err != nil {
		t.Fatalf("finish: %v", err)
	}
	if err := l.Emit(ctx); err != nil {
		t.Fatalf("emit: %v", err)
	}

	if store.Len() != 1 {
		t.Fatalf("expected 1 emitted event, got %d", store.Len())
	}

	var payload map[string]any
	if err := json.Unmarshal(bytes.TrimSpace(store.Raw()[0]), &payload); err != nil {
		t.Fatalf("unmarshal payload: %v", err)
	}

	if got := payload["service"]; got != "canonical-service" {
		t.Fatalf("expected canonical service to be kept, got %#v", got)
	}

	attrsObj, ok := payload["attrs"].(map[string]any)
	if !ok {
		t.Fatalf("expected top-level attrs object, got %#v", payload["attrs"])
	}
	if got := attrsObj["service"]; got != "attr-service" {
		t.Fatalf("expected attrs.service == attr-service, got %#v", attrsObj["service"])
	}
	if nested, ok := attrsObj["attrs"]; ok {
		t.Fatalf("attrs must not be doubly nested; got attrs.attrs = %#v", nested)
	}
	if v, ok := attrsObj["attrs.service"]; ok {
		t.Fatalf("attr key must not retain an 'attrs.' prefix in wire output; got %#v", v)
	}
}

// TestDeprecatedDuplicateFieldPolicyCompatibility verifies that deprecated
// DuplicateFieldPolicy constants retain their numeric values and runtime behavior.
func TestDeprecatedDuplicateFieldPolicyCompatibility(t *testing.T) {
	if CanonicalWins != 0 {
		t.Fatalf("CanonicalWins = %d, want 0", CanonicalWins)
	}
	if UserWins != 1 {
		t.Fatalf("UserWins = %d, want 1", UserWins)
	}
	if KeepBoth != 2 {
		t.Fatalf("KeepBoth = %d, want 2", KeepBoth)
	}
	if AttrWins != UserWins { //nolint:staticcheck // backward compatibility test
		t.Fatalf("AttrWins = %d, want UserWins (%d)", AttrWins, UserWins) //nolint:staticcheck // backward compatibility test
	}
	if AttrsWin != UserWins { //nolint:staticcheck // backward compatibility test
		t.Fatalf("AttrsWin = %d, want UserWins (%d)", AttrsWin, UserWins) //nolint:staticcheck // backward compatibility test
	}
	if KeepBothUnderAttrs != KeepBoth { //nolint:staticcheck // backward compatibility test
		t.Fatalf("KeepBothUnderAttrs = %d, want KeepBoth (%d)", KeepBothUnderAttrs, KeepBoth) //nolint:staticcheck // backward compatibility test
	}
	if DropDuplicateAttr != 3 { //nolint:staticcheck // backward compatibility test
		t.Fatalf("DropDuplicateAttr = %d, want 3", DropDuplicateAttr) //nolint:staticcheck // backward compatibility test
	}
	if ErrorOnDuplicate != 4 {
		t.Fatalf("ErrorOnDuplicate = %d, want 4", ErrorOnDuplicate)
	}

	t.Run("AttrWins", func(t *testing.T) {
		ev := &Event{
			Service: "canonical-service",
			Attrs:   []Attr{String("service", "attr-service")},
		}
		if err := applyDuplicateFieldPolicy(ev, AttrWins); err != nil { //nolint:staticcheck // backward compatibility test
			t.Fatalf("applyDuplicateFieldPolicy(AttrWins): %v", err)
		}
		if ev.Service != "attr-service" {
			t.Fatalf("Service = %q, want %q", ev.Service, "attr-service")
		}
		if len(ev.Attrs) != 0 {
			t.Fatalf("Attrs = %v, want empty", ev.Attrs)
		}
	})

	t.Run("AttrsWin", func(t *testing.T) {
		ev := &Event{
			Service: "canonical-service",
			Attrs:   []Attr{String("service", "attr-service")},
		}
		if err := applyDuplicateFieldPolicy(ev, AttrsWin); err != nil { //nolint:staticcheck // backward compatibility test
			t.Fatalf("applyDuplicateFieldPolicy(AttrsWin): %v", err)
		}
		if ev.Service != "attr-service" {
			t.Fatalf("Service = %q, want %q", ev.Service, "attr-service")
		}
		if len(ev.Attrs) != 0 {
			t.Fatalf("Attrs = %v, want empty", ev.Attrs)
		}
	})

	t.Run("KeepBothUnderAttrs", func(t *testing.T) {
		ev := &Event{
			Service: "canonical-service",
			Attrs:   []Attr{String("service", "attr-service")},
		}
		if err := applyDuplicateFieldPolicy(ev, KeepBothUnderAttrs); err != nil { //nolint:staticcheck // backward compatibility test
			t.Fatalf("applyDuplicateFieldPolicy(KeepBothUnderAttrs): %v", err)
		}
		if ev.Service != "canonical-service" {
			t.Fatalf("Service = %q, want %q", ev.Service, "canonical-service")
		}
		if len(ev.Attrs) != 1 || ev.Attrs[0].Key != "service" || ev.Attrs[0].Value != "attr-service" {
			t.Fatalf("Attrs = %v, want [service=attr-service]", ev.Attrs)
		}
	})

	t.Run("DropDuplicateAttr", func(t *testing.T) {
		ev := &Event{
			Service: "canonical-service",
			Attrs:   []Attr{String("service", "attr-service"), String("custom", "kept")},
		}
		if err := applyDuplicateFieldPolicy(ev, DropDuplicateAttr); err != nil { //nolint:staticcheck // backward compatibility test
			t.Fatalf("applyDuplicateFieldPolicy(DropDuplicateAttr): %v", err)
		}
		if ev.Service != "canonical-service" {
			t.Fatalf("Service = %q, want %q", ev.Service, "canonical-service")
		}
		if len(ev.Attrs) != 1 || ev.Attrs[0].Key != "custom" || ev.Attrs[0].Value != "kept" {
			t.Fatalf("Attrs = %v, want [custom=kept]", ev.Attrs)
		}
	})
}

func TestApplyDuplicateFieldPolicyInPlaceCompactionAndNonMutation(t *testing.T) {
	t.Run("ErrorOnDuplicateDoesNotMutateAttrs", func(t *testing.T) {
		backing := []Attr{
			String("custom.a", "1"),
			String("service", "dup"),
			String("custom.b", "2"),
		}
		ev := &Event{Attrs: backing}
		err := applyDuplicateFieldPolicy(ev, ErrorOnDuplicate)
		if err == nil {
			t.Fatal("expected DuplicateFieldError, got nil")
		}
		if len(ev.Attrs) != 3 || ev.Attrs[0].Key != "custom.a" || ev.Attrs[1].Key != "service" || ev.Attrs[2].Key != "custom.b" {
			t.Fatalf("ev.Attrs was mutated on ErrorOnDuplicate: %#v", ev.Attrs)
		}
	})

	t.Run("CanonicalWinsCompactsInPlaceAndClearsTail", func(t *testing.T) {
		backing := make([]Attr, 4)
		backing[0] = String("custom.a", "1")
		backing[1] = String("service", "dup1")
		backing[2] = String("custom.b", "2")
		backing[3] = String("method", "dup2")
		ev := &Event{Attrs: backing}

		if err := applyDuplicateFieldPolicy(ev, CanonicalWins); err != nil {
			t.Fatalf("applyDuplicateFieldPolicy: %v", err)
		}
		if len(ev.Attrs) != 2 || ev.Attrs[0].Key != "custom.a" || ev.Attrs[1].Key != "custom.b" {
			t.Fatalf("Attrs = %#v, want [custom.a custom.b]", ev.Attrs)
		}
		// Backing array tail slots must be zeroed so dropped strings/values are not retained.
		for i := 2; i < len(backing); i++ {
			if backing[i] != (Attr{}) {
				t.Fatalf("backing[%d] = %#v, want zero Attr", i, backing[i])
			}
		}
	})

	t.Run("UserWinsCompactsInPlaceAndClearsTail", func(t *testing.T) {
		backing := make([]Attr, 3)
		backing[0] = String("custom.a", "1")
		backing[1] = String("service", "override-svc")
		backing[2] = String("custom.b", "2")
		ev := &Event{Service: "orig", Attrs: backing}

		if err := applyDuplicateFieldPolicy(ev, UserWins); err != nil {
			t.Fatalf("applyDuplicateFieldPolicy: %v", err)
		}
		if ev.Service != "override-svc" {
			t.Fatalf("Service = %q, want override-svc", ev.Service)
		}
		if len(ev.Attrs) != 2 || ev.Attrs[0].Key != "custom.a" || ev.Attrs[1].Key != "custom.b" {
			t.Fatalf("Attrs = %#v, want [custom.a custom.b]", ev.Attrs)
		}
		if backing[2] != (Attr{}) {
			t.Fatalf("backing[2] = %#v, want zero Attr", backing[2])
		}
	})

	t.Run("ZeroAllocsWhenNoCanonicalKeyOrKeepBoth", func(t *testing.T) {
		ev := &Event{
			Attrs: []Attr{
				String("user.id", "u-1"),
				String("payment.provider", "stripe"),
			},
		}
		if allocs := testing.AllocsPerRun(50, func() {
			if err := applyDuplicateFieldPolicy(ev, CanonicalWins); err != nil {
				t.Fatalf("CanonicalWins: %v", err)
			}
		}); allocs != 0 {
			t.Fatalf("CanonicalWins without canonical keys allocs = %.1f, want 0", allocs)
		}

		evWithCanonical := &Event{
			Attrs: []Attr{String("service", "svc"), String("user.id", "u-1")},
		}
		if allocs := testing.AllocsPerRun(50, func() {
			if err := applyDuplicateFieldPolicy(evWithCanonical, KeepBoth); err != nil {
				t.Fatalf("KeepBoth: %v", err)
			}
		}); allocs != 0 {
			t.Fatalf("KeepBoth allocs = %.1f, want 0", allocs)
		}
	})
}

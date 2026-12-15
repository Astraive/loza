package nethttp

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/astraive/loza/sdks/go"
)

func enrichFromContextHelper(ctx context.Context, userID string, orderID string) error {
	time.Sleep(time.Millisecond)
	ev, ok := loza.FromContext(ctx)
	if !ok || ev == nil {
		return fmt.Errorf("expected active event in request context")
	}
	if err := loza.Enrich(ctx,
		loza.String("user.id", userID),
		loza.String("order.id", orderID),
	); err != nil {
		return err
	}
	return nil
}

func stringAttr(ev *loza.Event, key string) string {
	for _, attr := range ev.Attrs {
		if attr.Key == key {
			if s, ok := attr.Value.(string); ok {
				return s
			}
		}
	}
	return ""
}

func TestAsyncContextConformance(t *testing.T) {
	store := configureMemoryStore(t)

	handler := Middleware()(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		idx := strings.TrimPrefix(r.URL.Path, "/orders/")
		if err := enrichFromContextHelper(r.Context(), "user-"+idx, "order-"+idx); err != nil {
			t.Errorf("request %s: %v", idx, err)
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("ok"))
	}))

	const concurrency = 50
	var wg sync.WaitGroup
	wg.Add(concurrency)
	for i := 0; i < concurrency; i++ {
		i := i
		go func() {
			defer wg.Done()
			rr := httptest.NewRecorder()
			req := httptest.NewRequest(http.MethodGet, fmt.Sprintf("/orders/%d", i), nil)
			handler.ServeHTTP(rr, req)
			if rr.Code != http.StatusOK {
				t.Errorf("request %d: expected 200, got %d", i, rr.Code)
			}
		}()
	}
	wg.Wait()

	if store.Len() != concurrency {
		t.Fatalf("expected %d events, got %d", concurrency, store.Len())
	}

	seen := make(map[string]bool, concurrency)
	for _, ev := range store.Events() {
		idx := strings.TrimPrefix(ev.Path, "/orders/")
		wantUser := "user-" + idx
		wantOrder := "order-" + idx
		if got := stringAttr(ev, "user.id"); got != wantUser {
			t.Fatalf("path %s: expected user.id=%q, got %q (attrs=%+v)", ev.Path, wantUser, got, ev.Attrs)
		}
		if got := stringAttr(ev, "order.id"); got != wantOrder {
			t.Fatalf("path %s: expected order.id=%q, got %q (attrs=%+v)", ev.Path, wantOrder, got, ev.Attrs)
		}
		seen[wantUser] = true
	}
	if len(seen) != concurrency {
		t.Fatalf("expected %d distinct users, got %d", concurrency, len(seen))
	}
}

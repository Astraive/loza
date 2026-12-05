package fiber

import (
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	loza "github.com/astraive/loza/sdks/go"
	fiberpkg "github.com/gofiber/fiber/v2"
	fiberrecover "github.com/gofiber/fiber/v2/middleware/recover"
)

func configureFiber(t *testing.T, panicRecovery bool) *loza.MemorySinkStore {
	t.Helper()
	sink, store := loza.MemorySink()
	if err := loza.Configure(loza.Test().WithSink(sink).WithPanicRecovery(panicRecovery)); err != nil {
		t.Fatalf("configure: %v", err)
	}
	t.Cleanup(func() { _ = loza.Shutdown(context.Background()) })
	return store
}

func TestMiddlewareEmitsSuccessAndErrorEvents(t *testing.T) {
	store := configureFiber(t, false)
	app := fiberpkg.New()
	app.Use(Middleware())
	app.Get("/ok", func(c *fiberpkg.Ctx) error { return c.SendString("ok") })
	app.Get("/error", func(*fiberpkg.Ctx) error { return errors.New("handler failure") })
	for _, path := range []string{"/ok", "/error"} {
		req, err := http.NewRequest(http.MethodGet, path, nil)
		if err != nil {
			t.Fatalf("request: %v", err)
		}
		resp, err := app.Test(req)
		if err != nil {
			t.Fatalf("app.Test %s: %v", path, err)
		}
		if path == "/error" && resp.StatusCode != http.StatusInternalServerError {
			t.Fatalf("error response status = %d, want %d", resp.StatusCode, http.StatusInternalServerError)
		}
	}
	if err := loza.Flush(context.Background()); err != nil {
		t.Fatalf("Flush: %v", err)
	}
	if store.Len() != 2 {
		t.Fatalf("events = %d, want 2", store.Len())
	}
	events := store.Events()
	if events[1].Error == nil || events[1].StatusCode != http.StatusInternalServerError {
		t.Fatalf("default error event = %+v, want error with status %d", events[1], http.StatusInternalServerError)
	}
}

// TestMiddlewareRecordedStatusMatchesServedStatus guards against recording the
// handler's snapshot status when Fiber's error handler will overwrite it with a
// different value before the response is sent.
func TestMiddlewareRecordedStatusMatchesServedStatus(t *testing.T) {
	tests := []struct {
		name    string
		handler fiberpkg.Handler
		want    int
	}{
		{
			name: "plain error after setting a status is served as 500",
			handler: func(c *fiberpkg.Ctx) error {
				c.Status(http.StatusNotFound)
				return errors.New("handler failure")
			},
			want: http.StatusInternalServerError,
		},
		{
			name: "fiber error is served with its own code",
			handler: func(*fiberpkg.Ctx) error {
				return fiberpkg.NewError(http.StatusTeapot, "teapot")
			},
			want: http.StatusTeapot,
		},
		{
			name: "successful handler keeps its status",
			handler: func(c *fiberpkg.Ctx) error {
				return c.Status(http.StatusAccepted).SendString("accepted")
			},
			want: http.StatusAccepted,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			store := configureFiber(t, false)
			app := fiberpkg.New(fiberpkg.Config{ErrorHandler: WrapErrorHandler(nil)})
			app.Use(Middleware())
			app.Get("/case", tt.handler)

			req, err := http.NewRequest(http.MethodGet, "/case", nil)
			if err != nil {
				t.Fatalf("request: %v", err)
			}
			resp, err := app.Test(req)
			if err != nil {
				t.Fatalf("app.Test: %v", err)
			}
			if resp.StatusCode != tt.want {
				t.Fatalf("served status = %d, want %d", resp.StatusCode, tt.want)
			}
			if err := loza.Flush(context.Background()); err != nil {
				t.Fatalf("Flush: %v", err)
			}
			if store.Len() != 1 {
				t.Fatalf("events = %d, want 1", store.Len())
			}
			if got := store.Events()[0].StatusCode; got != tt.want {
				t.Fatalf("recorded status_code = %d, want %d (status actually served)", got, tt.want)
			}
		})
	}
}

func TestMiddlewareRecordsCustomErrorHandlerStatus(t *testing.T) {
	store := configureFiber(t, false)
	app := fiberpkg.New(fiberpkg.Config{
		ErrorHandler: WrapErrorHandler(func(c *fiberpkg.Ctx, _ error) error {
			return c.Status(http.StatusTeapot).SendString("custom error")
		}),
	})
	outerError := error(nil)
	app.Use(func(c *fiberpkg.Ctx) error {
		outerError = c.Next()
		return outerError
	})
	app.Use(Middleware())
	app.Get("/error", func(*fiberpkg.Ctx) error {
		return errors.New("handler failure")
	})

	req, err := http.NewRequest(http.MethodGet, "/error", nil)
	if err != nil {
		t.Fatalf("request: %v", err)
	}
	resp, err := app.Test(req)
	if err != nil {
		t.Fatalf("app.Test: %v", err)
	}
	if resp.StatusCode != http.StatusTeapot {
		t.Fatalf("served status = %d, want %d", resp.StatusCode, http.StatusTeapot)
	}
	if outerError == nil || outerError.Error() != "handler failure" {
		t.Fatalf("outer middleware error = %v, want handler failure", outerError)
	}
	if err := loza.Flush(context.Background()); err != nil {
		t.Fatalf("Flush: %v", err)
	}
	if store.Len() != 1 {
		t.Fatalf("events = %d, want 1", store.Len())
	}
	if got := store.Events()[0].StatusCode; got != http.StatusTeapot {
		t.Fatalf("recorded status_code = %d, want %d", got, http.StatusTeapot)
	}
}
func TestMiddlewareInitializesCustomErrorHandlerStatus(t *testing.T) {
	tests := []struct {
		name       string
		errorCode  int
		handler    fiberpkg.ErrorHandler
		wantStatus int
	}{
		{
			name:      "body only",
			errorCode: http.StatusUnprocessableEntity,
			handler: func(c *fiberpkg.Ctx, _ error) error {
				return c.SendString("custom error")
			},
			wantStatus: http.StatusUnprocessableEntity,
		},
		{
			name:      "explicit override",
			errorCode: http.StatusUnprocessableEntity,
			handler: func(c *fiberpkg.Ctx, _ error) error {
				return c.Status(http.StatusTeapot).SendString("custom error")
			},
			wantStatus: http.StatusTeapot,
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			configureFiber(t, false)
			app := fiberpkg.New(fiberpkg.Config{ErrorHandler: tc.handler})
			app.Use(Middleware())
			app.Get("/error", func(*fiberpkg.Ctx) error {
				return fiberpkg.NewError(tc.errorCode, "handler failure")
			})

			resp, err := app.Test(httptest.NewRequest(http.MethodGet, "/error", nil))
			if err != nil {
				t.Fatalf("app.Test: %v", err)
			}
			if resp.StatusCode != tc.wantStatus {
				t.Fatalf("served status = %d, want %d", resp.StatusCode, tc.wantStatus)
			}
		})
	}
}

func TestMiddlewareCompletesWhenInnerMiddlewareConsumesError(t *testing.T) {
	store := configureFiber(t, false)
	app := fiberpkg.New()
	// Fiber runs middleware in registration order, so telemetry is outside the
	// middleware that consumes the handler error and can observe its final status.
	app.Use(Middleware())
	app.Use(func(c *fiberpkg.Ctx) error {
		if err := c.Next(); err != nil {
			return c.Status(http.StatusTeapot).SendString("handled outside")
		}
		return nil
	})
	app.Get("/error", func(*fiberpkg.Ctx) error {
		return errors.New("handler failure")
	})

	req, err := http.NewRequest(http.MethodGet, "/error", nil)
	if err != nil {
		t.Fatalf("request: %v", err)
	}
	resp, err := app.Test(req)
	if err != nil {
		t.Fatalf("app.Test: %v", err)
	}
	if resp.StatusCode != http.StatusTeapot {
		t.Fatalf("served status = %d, want %d", resp.StatusCode, http.StatusTeapot)
	}
	if err := loza.Flush(context.Background()); err != nil {
		t.Fatalf("Flush: %v", err)
	}
	if store.Len() != 1 {
		t.Fatalf("events = %d, want 1", store.Len())
	}
	if got := store.Events()[0].StatusCode; got != http.StatusTeapot {
		t.Fatalf("recorded status_code = %d, want %d", got, http.StatusTeapot)
	}
}

func TestMiddlewareSkipsRouteForUnmatchedRequests(t *testing.T) {
	store := configureFiber(t, false)
	app := fiberpkg.New(fiberpkg.Config{ErrorHandler: WrapErrorHandler(nil)})
	app.Use(Middleware())
	app.Use("/missing", func(c *fiberpkg.Ctx) error { return c.Next() })
	app.Get("/users/:id", func(c *fiberpkg.Ctx) error {
		switch c.Params("id") {
		case "not-found":
			return fiberpkg.ErrNotFound
		case "method-not-allowed":
			return fiberpkg.ErrMethodNotAllowed
		default:
			return c.SendString("ok")
		}
	})

	requests := []struct {
		path       string
		statusCode int
		route      string
	}{
		{path: "/users/123", statusCode: http.StatusOK, route: "/users/:id"},
		{path: "/users/not-found", statusCode: http.StatusNotFound, route: "/users/:id"},
		{path: "/users/method-not-allowed", statusCode: http.StatusMethodNotAllowed, route: "/users/:id"},
		{path: "/missing/secret", statusCode: http.StatusNotFound},
	}
	for _, tc := range requests {
		req, err := http.NewRequest(http.MethodGet, tc.path, nil)
		if err != nil {
			t.Fatalf("request %s: %v", tc.path, err)
		}
		resp, err := app.Test(req)
		if err != nil {
			t.Fatalf("app.Test %s: %v", tc.path, err)
		}
		_ = resp.Body.Close()
		if resp.StatusCode != tc.statusCode {
			t.Errorf("status for %s = %d, want %d", tc.path, resp.StatusCode, tc.statusCode)
		}
	}

	if err := loza.Flush(context.Background()); err != nil {
		t.Fatalf("Flush: %v", err)
	}
	events := store.Events()
	if len(events) != len(requests) {
		t.Fatalf("events = %d, want %d", len(events), len(requests))
	}
	for i, tc := range requests {
		route, ok := events[i].Get("route")
		if tc.route == "" {
			if ok {
				t.Errorf("event %d recorded unmatched route %v; raw request paths must not be recorded", i, route)
			}
			continue
		}
		if !ok || route != tc.route {
			t.Errorf("event %d route = %v (ok=%v), want %q", i, route, ok, tc.route)
		}
	}
}

func TestMiddlewareMatchesRoutesWithDistinctFunctionHandlers(t *testing.T) {
	store := configureFiber(t, true)
	app := fiberpkg.New()
	app.Use(Middleware())
	makeHandler := func(shouldPanic bool) fiberpkg.Handler {
		return func(c *fiberpkg.Ctx) error {
			if shouldPanic {
				panic("boom")
			}
			return c.SendString("ok")
		}
	}
	app.Get("/users/:id", makeHandler(false))
	app.Get("/panic/:id", makeHandler(true))

	for _, path := range []string{"/users/123", "/panic/123"} {
		resp, err := app.Test(httptest.NewRequest(http.MethodGet, path, nil))
		if err != nil {
			t.Fatalf("app.Test %s: %v", path, err)
		}
		_ = resp.Body.Close()
	}

	if err := loza.Flush(context.Background()); err != nil {
		t.Fatalf("Flush: %v", err)
	}
	events := store.Events()
	if len(events) != 2 {
		t.Fatalf("events = %d, want 2", len(events))
	}
	if events[0].Route != "/users/:id" || events[0].Error != nil {
		t.Errorf("matched endpoint event = %+v, want route template and no error", events[0])
	}
	if events[1].Route != "/panic/:id" || events[1].Error == nil {
		t.Errorf("panic endpoint event = %+v, want route template and error", events[1])
	}
}

func TestMiddlewareTracksRoutesRegisteredAfterCache(t *testing.T) {
	store := configureFiber(t, false)
	app := fiberpkg.New()
	app.Use(Middleware())
	app.Get("/first", func(c *fiberpkg.Ctx) error { return c.SendString("first") })

	for _, path := range []string{"/first", "/second"} {
		if path == "/second" {
			app.Get(path, func(c *fiberpkg.Ctx) error { return c.SendString("second") })
		}
		req := httptest.NewRequest(http.MethodGet, path, nil)
		resp, err := app.Test(req)
		if err != nil {
			t.Fatalf("app.Test %s: %v", path, err)
		}
		_ = resp.Body.Close()
	}

	if err := loza.Flush(context.Background()); err != nil {
		t.Fatalf("Flush: %v", err)
	}
	events := store.Events()
	if len(events) != 2 {
		t.Fatalf("events = %d, want 2", len(events))
	}
	if events[1].Route != "/second" {
		t.Fatalf("route after registration = %q, want %q", events[1].Route, "/second")
	}
}

func TestMiddlewareRecoveredPanicOnlyAttributesEndpointRoute(t *testing.T) {
	tests := []struct {
		name, path, wantRoute string
	}{
		{name: "matched endpoint", path: "/x", wantRoute: "/x"},
		{name: "unmatched app.Use", path: "/x/other"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			store := configureFiber(t, true)
			app := fiberpkg.New()
			app.Use(Middleware())
			handlers := []fiberpkg.Handler{func(c *fiberpkg.Ctx) error {
				_ = c.Next()
				panic("boom")
			}}
			app.Group("/x", handlers...)
			app.Get("/x", handlers...)

			resp, err := app.Test(httptest.NewRequest(http.MethodGet, tc.path, nil))
			if err != nil {
				t.Fatalf("app.Test: %v", err)
			}
			_ = resp.Body.Close()
			if resp.StatusCode != http.StatusInternalServerError {
				t.Fatalf("panic status = %d, want %d", resp.StatusCode, http.StatusInternalServerError)
			}
			if err := loza.Flush(context.Background()); err != nil {
				t.Fatalf("Flush: %v", err)
			}
			events := store.Events()
			if len(events) != 1 {
				t.Fatalf("events = %d, want 1", len(events))
			}
			if events[0].Route != tc.wantRoute {
				t.Fatalf("panic route = %q, want %q", events[0].Route, tc.wantRoute)
			}
		})
	}
}

func TestMiddlewareRecoversPanicAndAddsRoute(t *testing.T) {
	store := configureFiber(t, true)
	app := fiberpkg.New()
	app.Use(Middleware(Config{Event: "fiber.custom"}))
	app.Get("/panic", func(*fiberpkg.Ctx) error { panic("boom") })
	req, err := http.NewRequest(http.MethodGet, "/panic", nil)
	if err != nil {
		t.Fatalf("request: %v", err)
	}
	resp, err := app.Test(req)
	if err != nil {
		t.Fatalf("app.Test: %v", err)
	}
	if resp.StatusCode != http.StatusInternalServerError {
		t.Fatalf("panic status = %d", resp.StatusCode)
	}
	if err := loza.Flush(context.Background()); err != nil {
		t.Fatalf("Flush: %v", err)
	}
	if store.Len() != 1 {
		t.Fatalf("events = %d, want 1", store.Len())
	}
	ev := store.Events()[0]
	if ev.Event != "fiber.custom" || ev.Error == nil {
		t.Fatalf("panic event = %+v", ev)
	}
	if ev.Route != "/panic" {
		t.Fatalf("panic event route = %q, want %q", ev.Route, "/panic")
	}
	if got := (panicErr{value: "x"}).Error(); got != "panic recovered: x" {
		t.Fatalf("panicErr = %q", got)
	}
}

// TestMiddlewarePanicValueNotEchoedToClient guards against disclosing the raw
// recovered panic value through Fiber's error handler, which writes err.Error()
// into the response body. The detail must remain in telemetry only.
func TestMiddlewarePanicValueNotEchoedToClient(t *testing.T) {
	const secret = "s3cr3t-panic-detail"
	store := configureFiber(t, true)

	errorHandlerCalled := false
	app := fiberpkg.New(fiberpkg.Config{
		ErrorHandler: func(c *fiberpkg.Ctx, err error) error {
			errorHandlerCalled = true
			return c.Status(fiberpkg.StatusInternalServerError).SendString(err.Error())
		},
	})
	app.Use(Middleware())
	app.Get("/panic", func(*fiberpkg.Ctx) error { panic(secret) })
	req, err := http.NewRequest(http.MethodGet, "/panic", nil)
	if err != nil {
		t.Fatalf("request: %v", err)
	}
	resp, err := app.Test(req)
	if err != nil {
		t.Fatalf("app.Test: %v", err)
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatalf("read body: %v", err)
	}
	if resp.StatusCode != http.StatusInternalServerError {
		t.Fatalf("panic status = %d", resp.StatusCode)
	}
	if strings.Contains(string(body), secret) {
		t.Fatalf("panic value disclosed to client in body: %q", body)
	}
	if errorHandlerCalled {
		t.Fatal("Fiber error handler was invoked with the panic error")
	}

	if err := loza.Flush(context.Background()); err != nil {
		t.Fatalf("Flush: %v", err)
	}
	if store.Len() != 1 {
		t.Fatalf("events = %d, want 1", store.Len())
	}
	ev := store.Events()[0]
	if ev.Error == nil || !strings.Contains(ev.Error.Message, secret) {
		t.Fatalf("telemetry lost panic detail: %+v", ev.Error)
	}
}

// A panic after the handler set a 4xx status must still record the status that
// Fiber serves (500), not the stale handler snapshot.
func TestMiddlewarePanicRecordsServedStatus(t *testing.T) {
	store := configureFiber(t, true)
	app := fiberpkg.New()
	app.Use(Middleware())
	app.Get("/panic", func(c *fiberpkg.Ctx) error {
		c.Status(http.StatusNotFound)
		panic("boom")
	})
	req, err := http.NewRequest(http.MethodGet, "/panic", nil)
	if err != nil {
		t.Fatalf("request: %v", err)
	}
	resp, err := app.Test(req)
	if err != nil {
		t.Fatalf("app.Test: %v", err)
	}
	if resp.StatusCode != http.StatusInternalServerError {
		t.Fatalf("served status = %d, want %d", resp.StatusCode, http.StatusInternalServerError)
	}
	if err := loza.Flush(context.Background()); err != nil {
		t.Fatalf("Flush: %v", err)
	}
	if store.Len() != 1 {
		t.Fatalf("events = %d, want 1", store.Len())
	}
	if got := store.Events()[0].StatusCode; got != http.StatusInternalServerError {
		t.Fatalf("recorded status_code = %d, want %d (status actually served)", got, http.StatusInternalServerError)
	}
}

// TestMiddlewareRePanicWithRecoveryDisabledStillEmits verifies that a started
// event is finished and emitted even when the panic is propagated to the caller
// because panic recovery is disabled (MASS-0497 / issue #721).
func TestMiddlewareRePanicWithRecoveryDisabledStillEmits(t *testing.T) {
	store := configureFiber(t, false)
	app := fiberpkg.New()
	// A server-level recover outside the middleware catches the propagated
	// panic so app.Test does not crash the test process.
	app.Use(fiberrecover.New())
	app.Use(Middleware(Config{Event: "fiber.norecov"}))
	app.Get("/panic", func(*fiberpkg.Ctx) error { panic("boom") })
	req, err := http.NewRequest(http.MethodGet, "/panic", nil)
	if err != nil {
		t.Fatalf("request: %v", err)
	}
	resp, err := app.Test(req)
	if err != nil {
		t.Fatalf("app.Test: %v", err)
	}
	if resp.StatusCode != http.StatusInternalServerError {
		t.Fatalf("served status = %d, want %d", resp.StatusCode, http.StatusInternalServerError)
	}
	if err := loza.Flush(context.Background()); err != nil {
		t.Fatalf("Flush: %v", err)
	}
	if store.Len() != 1 {
		t.Fatalf("events = %d, want 1", store.Len())
	}
	ev := store.Events()[0]
	if ev.Event != "fiber.norecov" || ev.Error == nil {
		t.Fatalf("panic event = %+v", ev)
	}
}

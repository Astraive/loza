package fiber

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"reflect"
	"sync"

	"github.com/astraive/loza/sdks/go"
	fiberpkg "github.com/gofiber/fiber/v2"
)

// Config controls fiber middleware behavior.
type Config struct {
	Event string
}

// Middleware starts and emits canonical events for fiber handlers. Install it
// before middleware that may consume handler errors so it can record the final
// response status. Use WrapErrorHandler when a custom error handler sets the
// response status, so the event records that status. An inner middleware cannot
// observe an outer middleware consuming an error after it returns; Fiber has no
// post-chain middleware hook.
func Middleware(cfg ...Config) fiberpkg.Handler {
	c := Config{}
	if len(cfg) > 0 {
		c = cfg[0]
	}
	return MiddlewareWithConfig(c)
}

// MiddlewareWithConfig starts and emits canonical events for fiber handlers.
// For lifecycle ordering requirements, see Middleware.
func MiddlewareWithConfig(cfg Config) fiberpkg.Handler {
	eventName := cfg.Event
	if eventName == "" {
		eventName = "http.request"
	}
	var endpointRoutes endpointRouteCache

	return func(c *fiberpkg.Ctx) (err error) {
		hdr := make(http.Header, 4)
		for _, name := range []string{"Traceparent", "Tracestate", "X-Trace-Id", "X-Request-Id"} {
			for _, v := range c.Request().Header.PeekAll(name) {
				hdr.Add(name, string(v))
			}
		}
		baseCtx, extracted := loza.ExtractHTTPContext(c.UserContext(), hdr)
		ctx := loza.StartEvent(baseCtx, loza.Params{
			Event:     eventName,
			Method:    c.Method(),
			Path:      c.Path(),
			RequestID: extracted.RequestID,
			TraceID:   extracted.TraceID,
			SpanID:    extracted.SpanID,
			ParentID:  extracted.ParentID,
		})
		c.SetUserContext(ctx)

		defer func() {
			if rec := recover(); rec != nil {
				if !loza.PanicRecoveryEnabled() {
					// The panic is intentionally propagated to the caller, but the
					// event started above must still be finished and emitted so it
					// is not orphaned when recovery is disabled.
					_ = loza.FinishError(ctx, panicErr{value: rec}, loza.Int("status_code", fiberpkg.StatusInternalServerError))
					_ = loza.Emit(ctx)
					panic(rec)
				}
				perr := panicErr{value: rec}
				// A recovered panic is a server error. Force the generic 500
				// status/body so a stale handler status is not served and the raw
				// panic value is never written to the response by Fiber's error
				// handler. SendStatus only writes a body when none exists yet, so
				// a partially written response is kept. Keep the detailed panic
				// value in telemetry only: returning it as the handler error would
				// make Fiber's error handler disclose it in the response body.
				status := effectiveStatus(perr)
				_ = c.SendStatus(status)
				enrichRoute(ctx, c, &endpointRoutes)
				_ = loza.FinishError(ctx, perr, loza.Int("status_code", status))
				_ = loza.Emit(ctx)
				err = nil
			}
		}()

		err = c.Next()
		matchedRoute := c.Route()
		if !isUnmatchedRoute(matchedRoute, c.App(), &endpointRoutes) {
			_ = loza.Set(ctx, loza.Route(matchedRoute.Path))
		}
		if err != nil {
			// Fiber invokes the configured error handler only after the entire
			// middleware chain returns. Initialize its response status with the
			// error's predicted status; a custom handler can still override it.
			status := effectiveStatus(err)
			c.Status(status)
			if isWrappedErrorHandler(c.App().Config().ErrorHandler) {
				c.Locals(errorEventContextKey, ctx)
				return err
			}
			_ = loza.FinishError(ctx, err, loza.Int("status_code", status))
			_ = loza.Emit(ctx)
			return err
		}
		_ = loza.Finish(ctx, "success", loza.Int("status_code", c.Response().StatusCode()))
		_ = loza.Emit(ctx)
		return nil
	}
}

const errorEventContextKey = "loza.fiber.error_event_context"

// WrapErrorHandler wraps Fiber's configured error handler so failed request
// events are emitted after that handler sets the response status. Configure the
// returned handler as fiber.Config.ErrorHandler alongside Middleware. Errors
// consumed by user middleware do not reach this wrapper.
func WrapErrorHandler(handler fiberpkg.ErrorHandler) fiberpkg.ErrorHandler {
	if handler == nil {
		handler = fiberpkg.DefaultErrorHandler
	}
	wrapped := func(c *fiberpkg.Ctx, err error) error {
		handlerErr := handler(c, err)
		if handlerErr != nil {
			_ = c.SendStatus(fiberpkg.StatusInternalServerError)
		}
		if ctx, ok := c.Locals(errorEventContextKey).(context.Context); ok {
			_ = loza.FinishError(ctx, err, loza.Int("status_code", c.Response().StatusCode()))
			_ = loza.Emit(ctx)
		}
		return nil
	}
	wrappedErrorHandlerPCOnce.Do(func() {
		wrappedErrorHandlerPC = reflect.ValueOf(wrapped).Pointer()
	})
	return wrapped
}

var (
	wrappedErrorHandlerPC     uintptr
	wrappedErrorHandlerPCOnce sync.Once
)

func isWrappedErrorHandler(handler fiberpkg.ErrorHandler) bool {
	return handler != nil &&
		wrappedErrorHandlerPC != 0 &&
		reflect.ValueOf(handler).Pointer() == wrappedErrorHandlerPC
}

// effectiveStatus reports the status Fiber's default error handler will serve
// for err: the code of a *fiber.Error, or 500 for any other error. The middleware
// records this value instead of the response status snapshot because Fiber
// invokes its error handler after the middleware returns and overwrites the
// handler's status. Recording the snapshot would emit a status_code that does
// not match the status the client actually receives.
func effectiveStatus(err error) int {
	var fiberErr *fiberpkg.Error
	if errors.As(err, &fiberErr) {
		return fiberErr.Code
	}
	return fiberpkg.StatusInternalServerError
}

// enrichRoute attaches a registered endpoint route to the event when available.
// GetRoutes(true) excludes app.Use routes, which can otherwise be mistaken for
// an endpoint during recovered-panic attribution.
func enrichRoute(ctx context.Context, c *fiberpkg.Ctx, cache *endpointRouteCache) {
	if route := c.Route(); route != nil && !isUnmatchedRoute(route, c.App(), cache) {
		if route.Path != "" {
			_ = loza.Set(ctx, loza.Route(route.Path))
		}
	}
}

type panicErr struct {
	value any
}

func (e panicErr) Error() string {
	return fmt.Sprintf("panic recovered: %v", e.value)
}

// endpointRouteCache stores Fiber's registered endpoint Route pointers. Ctx.Route
// returns the same pointer from the raw router stack, making pointer identity a
// stable registration identity even when separate handlers share a code pointer.
// Fiber does not expose Route.use, so inspect that private flag to exclude USE
// routes from Stack; GetRoutes(true) copies Route values and loses identity.
const maxCachedApps = 8

type cachedEndpointRoutes struct {
	app           *fiberpkg.App
	handlersCount uint32
	routes        map[*fiberpkg.Route]struct{}
}

type endpointRouteCache struct {
	mu   sync.Mutex
	apps []cachedEndpointRoutes // Most recently used first; bounded to maxCachedApps.
}

func (cache *endpointRouteCache) contains(app *fiberpkg.App, route *fiberpkg.Route) bool {
	if route == nil {
		return false
	}

	handlersCount := app.HandlersCount()
	cache.mu.Lock()
	defer cache.mu.Unlock()

	for i := range cache.apps {
		cached := &cache.apps[i]
		if cached.app != app {
			continue
		}
		if cached.handlersCount != handlersCount {
			cached.handlersCount = handlersCount
			cached.routes = registeredEndpointRoutes(app)
		}
		found := isRegisteredEndpoint(cached.routes, route)
		if i != 0 {
			entry := *cached
			copy(cache.apps[1:i+1], cache.apps[0:i])
			cache.apps[0] = entry
		}
		return found
	}

	entry := cachedEndpointRoutes{
		app:           app,
		handlersCount: handlersCount,
		routes:        registeredEndpointRoutes(app),
	}
	if len(cache.apps) == maxCachedApps {
		cache.apps = cache.apps[:maxCachedApps-1]
	}
	cache.apps = append(cache.apps, cachedEndpointRoutes{})
	copy(cache.apps[1:], cache.apps[:len(cache.apps)-1])
	cache.apps[0] = entry
	return isRegisteredEndpoint(entry.routes, route)
}

func registeredEndpointRoutes(app *fiberpkg.App) map[*fiberpkg.Route]struct{} {
	routes := make(map[*fiberpkg.Route]struct{})
	for _, methodRoutes := range app.Stack() {
		for _, route := range methodRoutes {
			useField := reflect.ValueOf(route).Elem().FieldByName("use")
			if useField.IsValid() && useField.Bool() {
				continue
			}
			routes[route] = struct{}{}
		}
	}
	return routes
}

func isRegisteredEndpoint(routes map[*fiberpkg.Route]struct{}, route *fiberpkg.Route) bool {
	_, ok := routes[route]
	return ok
}

// isUnmatchedRoute reports whether Fiber's current route is not a registered
// endpoint route. Ctx.Route can refer to an app.Use route when no endpoint
// matched; App.GetRoutes(true) excludes those middleware routes. Checking the
// route registry also avoids relying on the response status, since a matched
// handler can return a 404 or 405 error.
func isUnmatchedRoute(route *fiberpkg.Route, app *fiberpkg.App, cache *endpointRouteCache) bool {
	return !cache.contains(app, route)
}

package echo

import (
	"context"
	"fmt"
	"net/http"

	"github.com/astraive/loza/sdks/go"
	echopkg "github.com/labstack/echo/v4"
)

// Config controls echo middleware behavior.
type Config struct {
	Event string
}

// Middleware starts and emits canonical events for echo handlers.
func Middleware(cfg ...Config) echopkg.MiddlewareFunc {
	c := Config{}
	if len(cfg) > 0 {
		c = cfg[0]
	}
	return MiddlewareWithConfig(c)
}

// MiddlewareWithConfig starts and emits canonical events for echo handlers.
func MiddlewareWithConfig(cfg Config) echopkg.MiddlewareFunc {
	eventName := cfg.Event
	if eventName == "" {
		eventName = "http.request"
	}

	return func(next echopkg.HandlerFunc) echopkg.HandlerFunc {
		return func(c echopkg.Context) (err error) {
			req := c.Request()
			baseCtx, extracted := loza.ExtractHTTPContext(req.Context(), req.Header)
			ctx := loza.StartEvent(baseCtx, loza.Params{
				Event:     eventName,
				Method:    req.Method,
				Path:      req.URL.Path,
				Route:     c.Path(),
				RequestID: extracted.RequestID,
				TraceID:   extracted.TraceID,
				SpanID:    extracted.SpanID,
				ParentID:  extracted.ParentID,
			})
			c.SetRequest(req.WithContext(ctx))

			defer func() {
				if rec := recover(); rec != nil {
					if !loza.PanicRecoveryEnabled() {
						// The panic is intentionally propagated to the caller, but the
						// event started above must still be finished and emitted so it
						// is not orphaned when recovery is disabled.
						_ = loza.FinishError(ctx, panicErr{value: rec}, loza.Int("status_code", http.StatusInternalServerError))
						emitEvent(ctx, eventName)
						panic(rec)
					}
					if !c.Response().Committed {
						_ = c.NoContent(http.StatusInternalServerError)
					}
					err = panicErr{value: rec}
					_ = loza.FinishError(ctx, err, loza.Int("status_code", c.Response().Status))
					emitEvent(ctx, eventName)
				}
			}()

			err = next(c)
			if err != nil {
				// Handle the error here so the response status is final before the
				// event records it. Returning nil prevents Echo's ServeHTTP from
				// invoking the HTTP error handler a second time for the same error.
				c.Error(err)
				_ = loza.FinishError(ctx, err, loza.Int("status_code", c.Response().Status))
			} else {
				_ = loza.Finish(ctx, "success", loza.Int("status_code", c.Response().Status))
			}
			emitEvent(ctx, eventName)
			return nil
		}
	}
}

type panicErr struct {
	value any
}

func (e panicErr) Error() string {
	return fmt.Sprintf("panic recovered: %v", e.value)
}

// emitEvent emits the in-flight event and logs (rather than silently
// discarding) any delivery error so lost events are observable.
func emitEvent(ctx context.Context, eventName string) {
	if err := loza.Emit(ctx); err != nil {
		loza.ErrorContext(ctx, "echo middleware: failed to emit event", err, eventName+".emit")
	}
}

package main

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"time"

	"github.com/astraive/loza/sdks/go/src/core"
)

type scenarioResult struct {
	OK         bool   `json:"ok"`
	Error      string `json:"error,omitempty"`
	DurationMS int64  `json:"duration_ms"`
}

func sampleEvent(name string) []byte {
	return []byte(fmt.Sprintf(
		`{"schema_version":"v1","event_version":"v1","event_id":"evt-%s","timestamp":"2026-01-01T00:00:00Z","service":"checkout","event":"%s","kind":"event"}`,
		name, name,
	))
}

func runScenario(fn func() error) scenarioResult {
	started := time.Now()
	err := fn()
	res := scenarioResult{
		OK:         err == nil,
		DurationMS: time.Since(started).Milliseconds(),
	}
	if err != nil {
		res.Error = err.Error()
	}
	return res
}

func main() {
	baseURL := os.Getenv("LOZA_MOCK_BASE_URL")
	deadURL := os.Getenv("LOZA_DEAD_URL")
	if baseURL == "" || deadURL == "" {
		fmt.Fprintln(os.Stderr, "LOZA_MOCK_BASE_URL and LOZA_DEAD_URL are required")
		os.Exit(1)
	}

	ctx := context.Background()
	results := map[string]scenarioResult{}

	// 1. Default gzipped JSON envelope
	results["default_gzip_json"] = runScenario(func() error {
		sink, err := core.HTTPBatchSink(core.HTTPBatchSinkConfig{
			Endpoint: baseURL + "/v1/events/default",
			Service:  "checkout",
		})
		if err != nil {
			return err
		}
		if err := sink.WriteEvent(ctx, sampleEvent("default.gzip"), nil); err != nil {
			return err
		}
		return sink.Close(ctx)
	})

	// 2. Opt-in uncompressed NDJSON
	results["opt_in_ndjson_uncompressed"] = runScenario(func() error {
		sink, err := core.HTTPBatchSink(core.HTTPBatchSinkConfig{
			Endpoint:           baseURL + "/v1/events/ndjson",
			Service:            "checkout",
			DisableCompression: true,
			NDJSON:             true,
		})
		if err != nil {
			return err
		}
		if err := sink.WriteEvent(ctx, sampleEvent("ndjson.one"), nil); err != nil {
			return err
		}
		return sink.Close(ctx)
	})

	// 3. 429 retry with Retry-After and retry_after_ms clamped to maxDelay (4 attempts total)
	results["retry_429_clamped"] = runScenario(func() error {
		sink, err := core.HTTPBatchSink(core.HTTPBatchSinkConfig{
			Endpoint: baseURL + "/v1/events/retry-429",
			Service:  "checkout",
			Transport: core.NewHTTPTransport(core.HTTPTransportConfig{
				MaxRetries: 3,
				MaxBackoff: 25 * time.Millisecond,
			}),
		})
		if err != nil {
			return err
		}
		_ = sink.WriteEvent(ctx, sampleEvent("retry.429"), nil)
		return sink.Close(ctx)
	})

	// 4. 207 retryable ack succeeds on retry
	results["retry_207_ack"] = runScenario(func() error {
		sink, err := core.HTTPBatchSink(core.HTTPBatchSinkConfig{
			Endpoint: baseURL + "/v1/events/retry-207",
			Service:  "checkout",
			Transport: core.NewHTTPTransport(core.HTTPTransportConfig{
				MaxRetries: 3,
				MaxBackoff: 25 * time.Millisecond,
			}),
		})
		if err != nil {
			return err
		}
		if err := sink.WriteEvent(ctx, sampleEvent("retry.207"), nil); err != nil {
			return err
		}
		return sink.Close(ctx)
	})

	// 5. Connection-refused retry
	results["conn_refused_retry"] = runScenario(func() error {
		sink, err := core.HTTPBatchSink(core.HTTPBatchSinkConfig{
			Endpoint: deadURL,
			Service:  "checkout",
			Transport: core.NewHTTPTransport(core.HTTPTransportConfig{
				MaxRetries: 2,
				MaxBackoff: 30 * time.Millisecond,
				Timeout:    500 * time.Millisecond,
			}),
		})
		if err != nil {
			return err
		}
		_ = sink.WriteEvent(ctx, sampleEvent("conn.refused"), nil)
		return sink.Close(ctx)
	})

	// 6. Partial with invalid > 0 fails permanently
	results["partial_invalid_permanent"] = runScenario(func() error {
		sink, err := core.HTTPBatchSink(core.HTTPBatchSinkConfig{
			Endpoint: baseURL + "/v1/events/partial-invalid",
			Service:  "checkout",
			Transport: core.NewHTTPTransport(core.HTTPTransportConfig{
				MaxRetries: 3,
				MaxBackoff: 25 * time.Millisecond,
			}),
		})
		if err != nil {
			return err
		}
		_ = sink.WriteEvent(ctx, sampleEvent("partial.invalid"), nil)
		return sink.Close(ctx)
	})

	// 7. Partial with quarantined-only succeeds
	results["partial_quarantined_success"] = runScenario(func() error {
		sink, err := core.HTTPBatchSink(core.HTTPBatchSinkConfig{
			Endpoint: baseURL + "/v1/events/partial-quarantined",
			Service:  "checkout",
			Transport: core.NewHTTPTransport(core.HTTPTransportConfig{
				MaxRetries: 3,
				MaxBackoff: 25 * time.Millisecond,
			}),
		})
		if err != nil {
			return err
		}
		if err := sink.WriteEvent(ctx, sampleEvent("partial.quarantined"), nil); err != nil {
			return err
		}
		return sink.Close(ctx)
	})

	// 8. Malformed 202 response fails
	results["malformed_202_failure"] = runScenario(func() error {
		sink, err := core.HTTPBatchSink(core.HTTPBatchSinkConfig{
			Endpoint: baseURL + "/v1/events/malformed-202",
			Service:  "checkout",
			Transport: core.NewHTTPTransport(core.HTTPTransportConfig{
				MaxRetries: 1,
				MaxBackoff: 25 * time.Millisecond,
			}),
		})
		if err != nil {
			return err
		}
		_ = sink.WriteEvent(ctx, sampleEvent("malformed.202"), nil)
		return sink.Close(ctx)
	})

	// 9. Batch size and flush interval
	results["batch_size_and_timer"] = runScenario(func() error {
		sink, err := core.HTTPBatchSink(core.HTTPBatchSinkConfig{
			Endpoint:      baseURL + "/v1/events/batch",
			Service:       "checkout",
			BatchSize:     3,
			FlushInterval: 80 * time.Millisecond,
		})
		if err != nil {
			return err
		}
		for _, name := range []string{"b1", "b2", "b3", "b4"} {
			if err := sink.WriteEvent(ctx, sampleEvent(name), nil); err != nil {
				return err
			}
		}
		time.Sleep(200 * time.Millisecond)
		return sink.Close(ctx)
	})

	enc := json.NewEncoder(os.Stdout)
	if err := enc.Encode(results); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

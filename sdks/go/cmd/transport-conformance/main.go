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
	OK              bool   `json:"ok"`
	Error           string `json:"error,omitempty"`
	DurationMS      int64  `json:"duration_ms"`
	BatchSize       int    `json:"batch_size,omitempty"`
	FlushIntervalMS int64  `json:"flush_interval_ms,omitempty"`
	TimeoutMS       int64  `json:"timeout_ms,omitempty"`
	BaseDelayMS     int64  `json:"base_delay_ms,omitempty"`
	MaxDelayMS      int64  `json:"max_delay_ms,omitempty"`
	MaxRetries      int    `json:"max_retries,omitempty"`
	MaxQueueSize    int    `json:"max_queue_size,omitempty"`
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
			Endpoint:   baseURL + "/v1/events/retry-429",
			Service:    "checkout",
			MaxRetries: 3,
			BaseDelay:  5 * time.Millisecond,
			MaxBackoff: 25 * time.Millisecond,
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
			Endpoint:   baseURL + "/v1/events/retry-207",
			Service:    "checkout",
			MaxRetries: 3,
			BaseDelay:  5 * time.Millisecond,
			MaxBackoff: 25 * time.Millisecond,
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
			Endpoint:   deadURL,
			Service:    "checkout",
			MaxRetries: 2,
			BaseDelay:  15 * time.Millisecond,
			MaxBackoff: 30 * time.Millisecond,
			Timeout:    500 * time.Millisecond,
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
			Endpoint:   baseURL + "/v1/events/partial-invalid",
			Service:    "checkout",
			MaxRetries: 3,
			BaseDelay:  5 * time.Millisecond,
			MaxBackoff: 25 * time.Millisecond,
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
			Endpoint:   baseURL + "/v1/events/partial-quarantined",
			Service:    "checkout",
			MaxRetries: 3,
			BaseDelay:  5 * time.Millisecond,
			MaxBackoff: 25 * time.Millisecond,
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
			Endpoint:   baseURL + "/v1/events/malformed-202",
			Service:    "checkout",
			MaxRetries: 1,
			BaseDelay:  5 * time.Millisecond,
			MaxBackoff: 25 * time.Millisecond,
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

	// 10. Canonical defaults
	defaultSink, defaultSinkErr := core.HTTPBatchSink(core.HTTPBatchSinkConfig{
		Endpoint: baseURL + "/v1/events/default",
		Service:  "checkout",
	})
	if defaultSinkErr != nil {
		results["canonical_defaults"] = scenarioResult{OK: false, Error: defaultSinkErr.Error()}
	} else {
		type batchDefaults interface {
			BatchSize() int
			FlushInterval() time.Duration
			Timeout() time.Duration
			MaxBufferSize() int
			MaxRetries() int
			BaseDelay() time.Duration
			MaxBackoff() time.Duration
		}
		d, ok := defaultSink.(batchDefaults)
		_ = defaultSink.Close(ctx)
		if !ok {
			results["canonical_defaults"] = scenarioResult{OK: false, Error: "sink does not expose default getters"}
		} else {
			results["canonical_defaults"] = scenarioResult{
				OK:              true,
				BatchSize:       d.BatchSize(),
				FlushIntervalMS: d.FlushInterval().Milliseconds(),
				TimeoutMS:       d.Timeout().Milliseconds(),
				BaseDelayMS:     d.BaseDelay().Milliseconds(),
				MaxDelayMS:      d.MaxBackoff().Milliseconds(),
				MaxRetries:      d.MaxRetries(),
				MaxQueueSize:    d.MaxBufferSize(),
			}
		}
	}

	// 11. Timeout enforcement (100ms timeout with 0 retries aborts well before 500ms)
	results["timeout_enforcement"] = runScenario(func() error {
		sink, err := core.HTTPBatchSink(core.HTTPBatchSinkConfig{
			Endpoint:       baseURL + "/v1/events/slow",
			Service:        "checkout",
			BatchSize:      1,
			DisableRetries: true,
			Timeout:        100 * time.Millisecond,
		})
		if err != nil {
			return err
		}
		_ = sink.WriteEvent(ctx, sampleEvent("slow.timeout"), nil)
		return sink.Close(ctx)
	})

	// 12. Default base backoff timing (~100ms)
	results["default_base_backoff"] = runScenario(func() error {
		sink, err := core.HTTPBatchSink(core.HTTPBatchSinkConfig{
			Endpoint:   baseURL + "/v1/events/retry-backoff",
			Service:    "checkout",
			BatchSize:  1,
			MaxRetries: 1,
		})
		if err != nil {
			return err
		}
		if err := sink.WriteEvent(ctx, sampleEvent("backoff.default"), nil); err != nil {
			return err
		}
		return sink.Close(ctx)
	})

	// 13. DropOldest eviction (capacity 2 with d1, d2, d3 delivers d2, d3)
	results["drop_oldest_eviction"] = runScenario(func() error {
		sink, err := core.HTTPBatchSink(core.HTTPBatchSinkConfig{
			Endpoint:       baseURL + "/v1/events/drop-oldest",
			Service:        "checkout",
			BatchSize:      10,
			FlushInterval:  time.Hour,
			MaxBufferSize:  2,
			OverflowPolicy: "drop-oldest",
		})
		if err != nil {
			return err
		}
		for _, name := range []string{"d1", "d2", "d3"} {
			if err := sink.WriteEvent(ctx, sampleEvent(name), nil); err != nil {
				return err
			}
		}
		return sink.Close(ctx)
	})

	// 14. Bounded failed-batch requeuing
	results["bounded_requeue"] = runScenario(func() error {
		sink, err := core.HTTPBatchSink(core.HTTPBatchSinkConfig{
			Endpoint:       baseURL + "/v1/events/fail-then-ok",
			Service:        "checkout",
			BatchSize:      10,
			FlushInterval:  time.Hour,
			MaxBufferSize:  2,
			DisableRetries: true,
		})
		if err != nil {
			return err
		}
		for _, name := range []string{"r1", "r2", "r3"} {
			if err := sink.WriteEvent(ctx, sampleEvent(name), nil); err != nil {
				return err
			}
		}
		_ = sink.Flush(ctx) // expected 500 failure; requeues boundedly
		return sink.Close(ctx)
	})

	// 15. Non-empty source.service
	results["non_empty_source_service"] = runScenario(func() error {
		sink, err := core.HTTPBatchSink(core.HTTPBatchSinkConfig{
			Endpoint: baseURL + "/v1/events/empty-service",
			Service:  "",
		})
		if err != nil {
			return err
		}
		if err := sink.WriteEvent(ctx, sampleEvent("empty.svc"), nil); err != nil {
			return err
		}
		return sink.Close(ctx)
	})

	// 16. Default retries without manual transport override
	results["default_retry_no_override"] = runScenario(func() error {
		sink, err := core.HTTPBatchSink(core.HTTPBatchSinkConfig{
			Endpoint: baseURL + "/v1/events/default-retry",
			Service:  "checkout",
		})
		if err != nil {
			return err
		}
		if err := sink.WriteEvent(ctx, sampleEvent("default.retry"), nil); err != nil {
			return err
		}
		return sink.Close(ctx)
	})

	// 17. Explicit zero retries disables retries
	results["zero_retries_disabled"] = runScenario(func() error {
		sink, err := core.HTTPBatchSink(core.HTTPBatchSinkConfig{
			Endpoint:       baseURL + "/v1/events/zero-retries",
			Service:        "checkout",
			BatchSize:      1,
			DisableRetries: true,
		})
		if err != nil {
			return err
		}
		err = sink.WriteEvent(ctx, sampleEvent("zero.retries"), nil)
		return err
	})

	// 18. Non-JSON 429 retry
	results["non_json_429_retry"] = runScenario(func() error {
		sink, err := core.HTTPBatchSink(core.HTTPBatchSinkConfig{
			Endpoint:   baseURL + "/v1/events/non-json-429",
			Service:    "checkout",
			BatchSize:  1,
			MaxRetries: 2,
			BaseDelay:  10 * time.Millisecond,
			MaxBackoff: 50 * time.Millisecond,
		})
		if err != nil {
			return err
		}
		if err := sink.WriteEvent(ctx, sampleEvent("nonjson.429"), nil); err != nil {
			return err
		}
		return sink.Close(ctx)
	})

	// 19. Non-JSON 503 retry
	results["non_json_503_retry"] = runScenario(func() error {
		sink, err := core.HTTPBatchSink(core.HTTPBatchSinkConfig{
			Endpoint:   baseURL + "/v1/events/non-json-503",
			Service:    "checkout",
			BatchSize:  1,
			MaxRetries: 2,
			BaseDelay:  10 * time.Millisecond,
			MaxBackoff: 50 * time.Millisecond,
		})
		if err != nil {
			return err
		}
		if err := sink.WriteEvent(ctx, sampleEvent("nonjson.503"), nil); err != nil {
			return err
		}
		return sink.Close(ctx)
	})

	// 20. Post-close write at batch_size = 1
	results["post_close_write_batch_one"] = runScenario(func() error {
		sink, err := core.HTTPBatchSink(core.HTTPBatchSinkConfig{
			Endpoint:  baseURL + "/v1/events/post-close-1",
			Service:   "checkout",
			BatchSize: 1,
		})
		if err != nil {
			return err
		}
		if err := sink.Close(ctx); err != nil {
			return err
		}
		return sink.WriteEvent(ctx, sampleEvent("post.close.1"), nil)
	})

	// 21. Post-close write at batch_size > 1
	results["post_close_write_batched"] = runScenario(func() error {
		sink, err := core.HTTPBatchSink(core.HTTPBatchSinkConfig{
			Endpoint:      baseURL + "/v1/events/post-close-batched",
			Service:       "checkout",
			BatchSize:     10,
			FlushInterval: time.Hour,
		})
		if err != nil {
			return err
		}
		if err := sink.Close(ctx); err != nil {
			return err
		}
		return sink.WriteEvent(ctx, sampleEvent("post.close.batched"), nil)
	})

	// 22. DropNewest overflow policy
	results["overflow_drop_newest"] = runScenario(func() error {
		sink, err := core.HTTPBatchSink(core.HTTPBatchSinkConfig{
			Endpoint:       baseURL + "/v1/events/drop-newest",
			Service:        "checkout",
			BatchSize:      10,
			FlushInterval:  time.Hour,
			MaxBufferSize:  2,
			OverflowPolicy: "drop-newest",
		})
		if err != nil {
			return err
		}
		for _, name := range []string{"n1", "n2", "n3"} {
			if err := sink.WriteEvent(ctx, sampleEvent(name), nil); err != nil {
				return err
			}
		}
		return sink.Close(ctx)
	})

	// 23. Error overflow policy
	results["overflow_error"] = runScenario(func() error {
		sink, err := core.HTTPBatchSink(core.HTTPBatchSinkConfig{
			Endpoint:       baseURL + "/v1/events/overflow-error",
			Service:        "checkout",
			BatchSize:      10,
			FlushInterval:  time.Hour,
			MaxBufferSize:  2,
			OverflowPolicy: "error",
		})
		if err != nil {
			return err
		}
		if err := sink.WriteEvent(ctx, sampleEvent("e1"), nil); err != nil {
			return err
		}
		if err := sink.WriteEvent(ctx, sampleEvent("e2"), nil); err != nil {
			return err
		}
		if err := sink.WriteEvent(ctx, sampleEvent("e3"), nil); err == nil {
			return fmt.Errorf("expected overflow_policy='error' to reject write when full")
		}
		return sink.Close(ctx)
	})

	// 24. Block overflow policy
	results["overflow_block"] = runScenario(func() error {
		sink, err := core.HTTPBatchSink(core.HTTPBatchSinkConfig{
			Endpoint:       baseURL + "/v1/events/overflow-block",
			Service:        "checkout",
			BatchSize:      10,
			FlushInterval:  time.Hour,
			MaxBufferSize:  2,
			OverflowPolicy: "block",
			BlockTimeout:   50 * time.Millisecond,
		})
		if err != nil {
			return err
		}
		for _, name := range []string{"bk1", "bk2", "bk3"} {
			if err := sink.WriteEvent(ctx, sampleEvent(name), nil); err != nil {
				return err
			}
		}
		return sink.Close(ctx)
	})

	// 25. Bounded jitter backoff
	results["bounded_jitter"] = runScenario(func() error {
		sink, err := core.HTTPBatchSink(core.HTTPBatchSinkConfig{
			Endpoint:   baseURL + "/v1/events/jitter",
			Service:    "checkout",
			BatchSize:  1,
			MaxRetries: 3,
			BaseDelay:  40 * time.Millisecond,
			MaxBackoff: 120 * time.Millisecond,
		})
		if err != nil {
			return err
		}
		if err := sink.WriteEvent(ctx, sampleEvent("jitter.test"), nil); err != nil {
			return err
		}
		return sink.Close(ctx)
	})

	enc := json.NewEncoder(os.Stdout)
	if err := enc.Encode(results); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

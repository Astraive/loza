package main

import (
	"bytes"
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"math"
	"math/rand/v2"
	"net/http"
	"os"
	"os/signal"
	"sort"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	lozacollector "github.com/astraive/loza/collector"
	"golang.org/x/time/rate"
)

var version = lozacollector.Version

type Config struct {
	URL       string
	Events    int
	Workers   int
	BatchSize int
	APIKey    string
	BodySize  int
	Rate      int
	Duration  time.Duration
}

type Stats struct {
	accepted  int64
	invalid   int64
	rejected  int64
	errors    int64
	duration  time.Duration
	latMu     sync.Mutex
	latencies []time.Duration
}

func (s *Stats) recordLatency(d time.Duration) {
	s.latMu.Lock()
	s.latencies = append(s.latencies, d)
	s.latMu.Unlock()
}

func (s *Stats) snapshotLatencies() []time.Duration {
	s.latMu.Lock()
	defer s.latMu.Unlock()
	out := make([]time.Duration, len(s.latencies))
	copy(out, s.latencies)
	return out
}

func computeLatencyPercentiles(latencies []time.Duration) (p50, p95, p99 time.Duration, ok bool) {
	if len(latencies) == 0 {
		return 0, 0, 0, false
	}
	sorted := make([]time.Duration, len(latencies))
	copy(sorted, latencies)
	sort.Slice(sorted, func(i, j int) bool { return sorted[i] < sorted[j] })

	percentile := func(p float64) time.Duration {
		idx := int(math.Ceil(p*float64(len(sorted)))) - 1
		if idx < 0 {
			idx = 0
		}
		if idx >= len(sorted) {
			idx = len(sorted) - 1
		}
		return sorted[idx]
	}

	return percentile(0.50), percentile(0.95), percentile(0.99), true
}

func main() {
	if err := run(os.Args[1:]); err != nil {
		fmt.Fprintf(os.Stderr, "loza-loadgen: %v\n", err)
		os.Exit(1)
	}
}

func run(args []string) error {
	cfg := Config{
		URL:       "http://localhost:9308/ingest",
		Events:    10000,
		Workers:   4,
		BatchSize: 100,
		APIKey:    "",
		BodySize:  512,
		Rate:      0,
		Duration:  0,
	}

	fs := flag.NewFlagSet("loza-loadgen", flag.ContinueOnError)
	url := fs.String("url", cfg.URL, "collector URL")
	events := fs.Int("events", cfg.Events, "total events to send (ignored when -duration > 0)")
	workers := fs.Int("workers", cfg.Workers, "concurrent workers")
	batchSize := fs.Int("batch", cfg.BatchSize, "batch size per request")
	apiKey := fs.String("api-key", cfg.APIKey, "API key for auth")
	bodySize := fs.Int("body-size", cfg.BodySize, "average body size in bytes")
	targetRate := fs.Int("rate", cfg.Rate, "target events per second (0 = unlimited)")
	duration := fs.Duration("duration", cfg.Duration, "run duration (e.g. 60s); overrides -events when > 0")
	if err := fs.Parse(args); err != nil {
		return err
	}

	cfg.URL = *url
	cfg.Events = *events
	cfg.Workers = *workers
	cfg.BatchSize = *batchSize
	cfg.APIKey = *apiKey
	cfg.BodySize = *bodySize
	cfg.Rate = *targetRate
	cfg.Duration = *duration

	if err := validateConfig(cfg); err != nil {
		return err
	}

	fmt.Printf("LOZA Load Generator v%s\n", version)
	fmt.Printf("Target: %s\n", cfg.URL)
	if cfg.Duration > 0 {
		fmt.Printf("Duration: %v, Rate: %d events/sec, Workers: %d, Batch: %d\n", cfg.Duration, cfg.Rate, cfg.Workers, cfg.BatchSize)
	} else {
		fmt.Printf("Events: %d, Rate: %d events/sec, Workers: %d, Batch: %d\n", cfg.Events, cfg.Rate, cfg.Workers, cfg.BatchSize)
	}
	fmt.Println()

	return runLoadTest(cfg)
}

// validateConfig rejects flag combinations that would otherwise cause the
// load generator to panic (e.g. dividing the event count by zero workers).
func validateConfig(cfg Config) error {
	if cfg.Workers <= 0 {
		return fmt.Errorf("workers must be greater than 0, got %d", cfg.Workers)
	}
	if cfg.Events < 0 {
		return fmt.Errorf("events must be non-negative, got %d", cfg.Events)
	}
	if cfg.BatchSize < 0 {
		return fmt.Errorf("batch must be non-negative, got %d", cfg.BatchSize)
	}
	if cfg.Rate < 0 {
		return fmt.Errorf("rate must be non-negative, got %d", cfg.Rate)
	}
	if cfg.Duration < 0 {
		return fmt.Errorf("duration must be non-negative, got %v", cfg.Duration)
	}
	return nil
}

func runLoadTest(cfg Config) error {
	client := &http.Client{Timeout: 30 * time.Second}
	stats := &Stats{}

	// Graceful shutdown
	ctx, cancel := context.WithCancel(context.Background())
	if cfg.Duration > 0 {
		ctx, cancel = context.WithTimeout(ctx, cfg.Duration)
	}
	defer cancel()

	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, syscall.SIGINT, syscall.SIGTERM)
	defer signal.Stop(sigCh)
	go func() {
		select {
		case <-sigCh:
			fmt.Println("\nShutting down...")
			cancel()
		case <-ctx.Done():
		}
	}()

	effectiveBatch := cfg.BatchSize
	if effectiveBatch <= 0 {
		effectiveBatch = 1
	}

	var limiter *rate.Limiter
	if cfg.Rate > 0 {
		limiter = rate.NewLimiter(rate.Limit(cfg.Rate), effectiveBatch)
	}

	start := time.Now()

	var wg sync.WaitGroup

	for w := 0; w < cfg.Workers; w++ {
		wg.Add(1)
		go func(workerID int) {
			defer wg.Done()
			runWorker(ctx, client, cfg, workerID, workerEventCount(cfg.Events, cfg.Workers, workerID), limiter, stats)
		}(w)
	}

	// Wait for completion or cancellation
	wg.Wait()

	stats.duration = time.Since(start)

	// Print results
	fmt.Println()
	fmt.Println("=== Results ===")
	fmt.Printf("Duration:    %v\n", stats.duration)
	fmt.Printf("Accepted:    %d\n", stats.accepted)
	fmt.Printf("Invalid:     %d\n", stats.invalid)
	fmt.Printf("Rejected:    %d\n", stats.rejected)
	fmt.Printf("Errors:      %d\n", stats.errors)
	fmt.Printf("Throughput:  %s events/sec\n", formatThroughput(stats.accepted, stats.duration))
	if p50, p95, p99, ok := computeLatencyPercentiles(stats.snapshotLatencies()); ok {
		fmt.Printf("Latency p50: %v\n", p50)
		fmt.Printf("Latency p95: %v\n", p95)
		fmt.Printf("Latency p99: %v\n", p99)
	} else {
		fmt.Println("Latency p50: n/a")
		fmt.Println("Latency p95: n/a")
		fmt.Println("Latency p99: n/a")
	}

	return nil
}

// workerEventCount returns the number of events assigned to the worker with the
// given index. Events are split evenly across workers, and any remainder from
// events/workers is handed out one apiece to the first workers, so the counts
// across all workers always sum to exactly events. This also covers the case
// where events < workers (some workers receive zero events).
func workerEventCount(events, workers, workerID int) int {
	if workers <= 0 {
		return 0
	}
	count := events / workers
	if workerID < events%workers {
		count++
	}
	return count
}

// formatThroughput renders the events/sec rate for the report. A non-positive
// duration (for example a degenerate run started with -events 0) would
// otherwise make the division yield NaN or +Inf, so it is reported as "n/a".
func formatThroughput(accepted int64, d time.Duration) string {
	if secs := d.Seconds(); secs > 0 {
		return fmt.Sprintf("%.2f", float64(accepted)/secs)
	}
	return "n/a"
}

func runWorker(ctx context.Context, client *http.Client, cfg Config, workerID, count int, limiter *rate.Limiter, stats *Stats) {
	rng := rand.New(rand.NewPCG(uint64(workerID), 0))
	batchSize := cfg.BatchSize
	if batchSize <= 0 {
		batchSize = 1
	}
	batch := make([]json.RawMessage, 0, batchSize)

	if cfg.Duration > 0 {
		for ctx.Err() == nil {
			for i := 0; i < batchSize && ctx.Err() == nil; i++ {
				batch = append(batch, json.RawMessage(generateEvent(rng, cfg.BodySize)))
			}
			if len(batch) == 0 {
				break
			}
			if limiter != nil {
				if err := limiter.WaitN(ctx, len(batch)); err != nil {
					break
				}
			}
			sendBatch(ctx, client, cfg, batch, stats)
			batch = batch[:0]
		}
		return
	}

	for i := 0; i < count && ctx.Err() == nil; i++ {
		event := json.RawMessage(generateEvent(rng, cfg.BodySize))
		batch = append(batch, event)

		if len(batch) >= batchSize || i == count-1 {
			if limiter != nil {
				if err := limiter.WaitN(ctx, len(batch)); err != nil {
					break
				}
			}
			sendBatch(ctx, client, cfg, batch, stats)
			batch = batch[:0]
		}
	}
}

func generateEvent(rng *rand.Rand, bodySize int) []byte {
	event := map[string]any{
		"event_id":    fmt.Sprintf("evt-%d-%d", rng.Int64(), time.Now().UnixNano()),
		"event":       "loadtest.event",
		"service":     "loadtest",
		"timestamp":   time.Now().UTC().Format(time.RFC3339Nano),
		"method":      "GET",
		"path":        fmt.Sprintf("/api/test/%d", rng.IntN(1000)),
		"status_code": 200,
		"duration_ms": rng.IntN(500),
		"user_id":     fmt.Sprintf("user-%d", rng.IntN(10000)),
		"payload":     randomString(rng, bodySize),
	}
	data, _ := json.Marshal(event)
	return data
}

func randomString(rng *rand.Rand, n int) string {
	const letters = "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789"
	b := make([]byte, n)
	for i := range b {
		b[i] = letters[rng.IntN(len(letters))]
	}
	return string(b)
}

func sendBatch(ctx context.Context, client *http.Client, cfg Config, batch []json.RawMessage, stats *Stats) {
	if len(batch) == 0 {
		return
	}

	body, err := json.Marshal(map[string]any{"events": batch})
	if err != nil {
		atomic.AddInt64(&stats.errors, int64(len(batch)))
		return
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, cfg.URL, bytes.NewReader(body))
	if err != nil {
		atomic.AddInt64(&stats.errors, int64(len(batch)))
		return
	}
	req.Header.Set("Content-Type", "application/json")
	if cfg.APIKey != "" {
		req.Header.Set("X-API-Key", cfg.APIKey)
	}

	reqStart := time.Now()
	resp, err := client.Do(req)
	reqLatency := time.Since(reqStart)
	if err != nil {
		if ctx.Err() != nil {
			return
		}
		atomic.AddInt64(&stats.errors, int64(len(batch)))
		return
	}
	defer resp.Body.Close()
	stats.recordLatency(reqLatency)

	if resp.StatusCode < http.StatusOK || resp.StatusCode >= http.StatusMultipleChoices {
		_, _ = io.Copy(io.Discard, resp.Body)
		atomic.AddInt64(&stats.errors, int64(len(batch)))
		return
	}

	var result struct {
		Accepted int `json:"accepted"`
		Invalid  int `json:"invalid"`
		Rejected int `json:"rejected"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&result); err != nil {
		atomic.AddInt64(&stats.errors, int64(len(batch)))
		return
	}

	atomic.AddInt64(&stats.accepted, int64(result.Accepted))
	atomic.AddInt64(&stats.invalid, int64(result.Invalid))
	atomic.AddInt64(&stats.rejected, int64(result.Rejected))
}

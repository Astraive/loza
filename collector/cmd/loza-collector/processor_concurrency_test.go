package main

import (
	"bufio"
	"bytes"
	"context"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	collectorevent "github.com/astraive/loza/collector/internal/event"
	"golang.org/x/time/rate"
)

type syncTestSink struct {
	count atomic.Int64
}

func (s *syncTestSink) Name() string { return "sync-test" }
func (s *syncTestSink) WriteEvent(_ context.Context, _ []byte, _ *collectorevent.Event) error {
	s.count.Add(1)
	return nil
}
func (s *syncTestSink) Flush(_ context.Context) error { return nil }
func (s *syncTestSink) Close(_ context.Context) error { return nil }

// TestTailBroadcastConcurrentWithDisconnects exercises broadcastTail alongside
// rapid addTailSubscriber and removeTailSubscriber disconnects (including
// duplicate removals and full subscriber buffers) under -race.
func TestTailBroadcastConcurrentWithDisconnects(t *testing.T) {
	state := &collectorState{}

	// Add a subscriber with a tiny buffer that is never drained to verify
	// broadcastTail remains non-blocking under tailMu.RLock().
	slowCh := make(chan []byte, 1)
	state.addTailSubscriber(slowCh)
	defer state.removeTailSubscriber(slowCh)

	stop := make(chan struct{})
	var wg sync.WaitGroup

	const broadcasters = 6
	for i := 0; i < broadcasters; i++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			payload := []byte(fmt.Sprintf(`{"event_id":"evt-%d","msg":"tail"}`, id))
			for {
				select {
				case <-stop:
					return
				default:
					state.broadcastTail(payload)
				}
			}
		}(i)
	}

	const churnWorkers = 6
	const cyclesPerWorker = 200
	var churnWG sync.WaitGroup
	for i := 0; i < churnWorkers; i++ {
		churnWG.Add(1)
		go func() {
			defer churnWG.Done()
			for j := 0; j < cyclesPerWorker; j++ {
				ch := make(chan []byte, 2)
				state.addTailSubscriber(ch)
				select {
				case <-ch:
				default:
				}
				state.removeTailSubscriber(ch)
				// Calling removeTailSubscriber a second time on the same
				// channel must be a safe no-op and never double-close.
				state.removeTailSubscriber(ch)
			}
		}()
	}

	churnWG.Wait()
	close(stop)
	wg.Wait()
}

// TestProcessorConcurrentReloadSchemaPublishAndShutdown stresses handleIngest,
// handleIngestBatch, and processSpoolEvent concurrently against
// reloadCollectorState, handleSchemaPublish, and closeReliability under -race.
func TestProcessorConcurrentReloadSchemaPublishAndShutdown(t *testing.T) {
	dir := t.TempDir()
	cfgPath := filepath.Join(dir, "loza.yaml")
	registryPath := filepath.Join(dir, "schema_registry.json")
	writeRaceReloadConfig(t, cfgPath, "v1")

	cfg, err := loadCollectorConfigFromArgs([]string{"-c", cfgPath})
	if err != nil {
		t.Fatalf("load config: %v", err)
	}
	cfg.schemaRegistryFile = registryPath
	cfg.schemaMode = "off"
	cfg.reliabilityMode = "direct"

	state := &collectorState{
		cfg:          cfg,
		ingestSink:   &syncTestSink{},
		rateLimiter:  rate.NewLimiter(rate.Inf, 0),
		rng:          randSourceForTests(),
		dedupeSeenAt: make(map[string]time.Time),
	}
	state.ready.Store(true)
	state.sinkHealthy.Store(true)
	state.spoolHealthy.Store(true)
	state.diskHealthy.Store(true)

	if err := state.ensureProcessor(); err != nil {
		t.Fatalf("ensureProcessor: %v", err)
	}

	rawEvent := []byte(`{"event_id":"evt-1","schema_version":"v1","event_version":"v1","timestamp":"2026-08-24T00:00:00Z","message":"ok"}`)

	stop := make(chan struct{})
	var workersWG sync.WaitGroup

	// Concurrent handleIngest callers.
	for i := 0; i < 4; i++ {
		workersWG.Add(1)
		go func() {
			defer workersWG.Done()
			for {
				select {
				case <-stop:
					return
				default:
				}
				req := httptest.NewRequest(http.MethodPost, "/ingest", bytes.NewReader(rawEvent))
				req.Header.Set("Content-Type", "application/json")
				rec := httptest.NewRecorder()
				state.handleIngest(rec, req)
			}
		}()
	}

	// Concurrent handleIngestBatch callers.
	for i := 0; i < 4; i++ {
		workersWG.Add(1)
		go func() {
			defer workersWG.Done()
			for {
				select {
				case <-stop:
					return
				default:
				}
				_, _ = state.handleIngestBatch(context.Background(), [][]byte{rawEvent})
			}
		}()
	}

	// Concurrent processSpoolEvent callers.
	for i := 0; i < 4; i++ {
		workersWG.Add(1)
		go func() {
			defer workersWG.Done()
			for {
				select {
				case <-stop:
					return
				default:
				}
				state.processSpoolEvent(spoolDelivery{payload: rawEvent})
			}
		}()
	}

	// Concurrent reloadCollectorState and handleSchemaPublish mutators.
	var mutatorsWG sync.WaitGroup
	mutatorsWG.Add(1)
	go func() {
		defer mutatorsWG.Done()
		for i := 0; i < 25; i++ {
			_ = reloadCollectorState(state)
		}
	}()

	mutatorsWG.Add(1)
	go func() {
		defer mutatorsWG.Done()
		for i := 0; i < 25; i++ {
			body := fmt.Sprintf(`{"schema_version":"v1","event_version":"v%d","required_fields":["message"]}`, i%3+1)
			req := httptest.NewRequest(http.MethodPost, "/v1/schemas/publish", strings.NewReader(body))
			rec := httptest.NewRecorder()
			state.handleSchemaPublish(rec, req)
		}
	}()

	mutatorsWG.Wait()

	// Trigger shutdown while ingest and spool workers are still active.
	state.closeReliability()
	time.Sleep(20 * time.Millisecond)

	close(stop)
	workersWG.Wait()

	// After teardown, processEvent must report errProcessorClosed without panicking.
	if _, err := state.processEvent(context.Background(), rawEvent); err != errProcessorClosed {
		t.Fatalf("processEvent after closeReliability: got %v, want %v", err, errProcessorClosed)
	}
}

// startStubRedisServer launches a minimal RESP server that records commands
// (AUTH, SELECT, PING, SET, etc.) and replies with +OK / +PONG so
// ensureProcessor can be verified end-to-end with DedupeBackend="redis".
func startStubRedisServer(t *testing.T) (string, func() [][]string) {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen stub redis: %v", err)
	}
	t.Cleanup(func() { _ = ln.Close() })

	var (
		mu       sync.Mutex
		commands [][]string
	)

	go func() {
		for {
			conn, err := ln.Accept()
			if err != nil {
				return
			}
			go func(c net.Conn) {
				defer func() { _ = c.Close() }()
				r := bufio.NewReader(c)
				for {
					cmd, err := readRESPCommand(r)
					if err != nil {
						return
					}
					mu.Lock()
					commands = append(commands, cmd)
					mu.Unlock()

					if len(cmd) == 0 {
						continue
					}
					switch strings.ToUpper(cmd[0]) {
					case "PING":
						_, _ = io.WriteString(c, "+PONG\r\n")
					case "HELLO":
						// Tell go-redis to fall back to RESP2 + AUTH/SELECT.
						_, _ = io.WriteString(c, "-ERR unknown command 'HELLO'\r\n")
					default:
						_, _ = io.WriteString(c, "+OK\r\n")
					}
				}
			}(conn)
		}
	}()

	snapshot := func() [][]string {
		mu.Lock()
		defer mu.Unlock()
		out := make([][]string, len(commands))
		for i, c := range commands {
			out[i] = append([]string(nil), c...)
		}
		return out
	}
	return ln.Addr().String(), snapshot
}

func readRESPCommand(r *bufio.Reader) ([]string, error) {
	line, err := r.ReadString('\n')
	if err != nil {
		return nil, err
	}
	line = strings.TrimSuffix(strings.TrimSuffix(line, "\n"), "\r")
	if !strings.HasPrefix(line, "*") {
		return strings.Fields(line), nil
	}
	count, err := strconv.Atoi(line[1:])
	if err != nil {
		return nil, err
	}
	args := make([]string, 0, count)
	for i := 0; i < count; i++ {
		lenLine, err := r.ReadString('\n')
		if err != nil {
			return nil, err
		}
		lenLine = strings.TrimSuffix(strings.TrimSuffix(lenLine, "\n"), "\r")
		if !strings.HasPrefix(lenLine, "$") {
			return nil, fmt.Errorf("unexpected RESP bulk header %q", lenLine)
		}
		n, err := strconv.Atoi(lenLine[1:])
		if err != nil {
			return nil, err
		}
		buf := make([]byte, n+2)
		if _, err := io.ReadFull(r, buf); err != nil {
			return nil, err
		}
		args = append(args, string(buf[:n]))
	}
	return args, nil
}

// TestEnsureProcessorPreservesRedisDedupeConfig verifies that lazy processor
// construction via ensureProcessor retains all Redis deduplication settings
// and callbacks identically to startup initialization.
func TestEnsureProcessorPreservesRedisDedupeConfig(t *testing.T) {
	redisAddr, recordedCommands := startStubRedisServer(t)

	cfg := testCollectorConfig()
	cfg.dedupeEnabled = true
	cfg.dedupeKey = "event_id"
	cfg.dedupeWindow = 30 * time.Second
	cfg.dedupeBackend = "redis"
	cfg.dedupeRedisAddr = redisAddr
	cfg.dedupeRedisPassword = "test-redis-password"
	cfg.dedupeRedisDB = 4
	cfg.dedupeRedisPrefix = "loza:custom-dedupe:"
	cfg.privacyMode = "warn"
	cfg.privacyBlocklist = []string{"password"}
	cfg.privacyAllowlist = []string{"event_id"}
	cfg.secretScan = true

	state := &collectorState{
		cfg:          cfg,
		ingestSink:   &fakeSink{},
		rng:          randSourceForTests(),
		dedupeSeenAt: make(map[string]time.Time),
	}
	t.Cleanup(state.closeReliability)

	built := state.buildProcessorConfig()
	if built.DedupeBackend != "redis" {
		t.Fatalf("DedupeBackend = %q, want redis", built.DedupeBackend)
	}
	if built.DedupeRedisAddr != redisAddr {
		t.Fatalf("DedupeRedisAddr = %q, want %q", built.DedupeRedisAddr, redisAddr)
	}
	if built.DedupeRedisPassword != "test-redis-password" {
		t.Fatalf("DedupeRedisPassword = %q, want test-redis-password", built.DedupeRedisPassword)
	}
	if built.DedupeRedisDB != 4 {
		t.Fatalf("DedupeRedisDB = %d, want 4", built.DedupeRedisDB)
	}
	if built.DedupeRedisPrefix != "loza:custom-dedupe:" {
		t.Fatalf("DedupeRedisPrefix = %q, want loza:custom-dedupe:", built.DedupeRedisPrefix)
	}
	if built.OnDiskFull == nil || built.OnDLQWriteFail == nil || built.OnSchemaWarn == nil || built.LogFunc == nil {
		t.Fatal("expected OnDiskFull, OnDLQWriteFail, OnSchemaWarn, and LogFunc callbacks to be populated")
	}

	if err := state.ensureProcessor(); err != nil {
		t.Fatalf("ensureProcessor with redis backend: %v", err)
	}

	res, err := state.processEvent(context.Background(), []byte(`{"event_id":"evt-redis-1","message":"hello"}`))
	if err != nil {
		t.Fatalf("processEvent: %v", err)
	}
	if res.Err != nil {
		t.Fatalf("processEvent result error: %v", res.Err)
	}

	var sawAuth, sawSelect, sawSetWithPrefix bool
	for _, cmd := range recordedCommands() {
		if len(cmd) == 0 {
			continue
		}
		switch strings.ToUpper(cmd[0]) {
		case "AUTH":
			if len(cmd) >= 2 && cmd[len(cmd)-1] == "test-redis-password" {
				sawAuth = true
			}
		case "SELECT":
			if len(cmd) >= 2 && cmd[1] == "4" {
				sawSelect = true
			}
		case "SET":
			if len(cmd) >= 2 && strings.HasPrefix(cmd[1], "loza:custom-dedupe:") {
				sawSetWithPrefix = true
			}
		}
	}
	if !sawAuth {
		t.Fatalf("expected Redis AUTH with configured password, commands=%v", recordedCommands())
	}
	if !sawSelect {
		t.Fatalf("expected Redis SELECT 4, commands=%v", recordedCommands())
	}
	if !sawSetWithPrefix {
		t.Fatalf("expected Redis SET with prefix loza:custom-dedupe:, commands=%v", recordedCommands())
	}
}

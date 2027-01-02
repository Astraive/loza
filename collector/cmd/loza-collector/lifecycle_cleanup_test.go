package main

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"net/http"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	collectorevent "github.com/astraive/loza/collector/internal/event"
	"github.com/astraive/loza/collector/internal/fanout"
)

type lifecycleTrackingSink struct {
	mu      sync.Mutex
	name    string
	flushed int
	closed  int
	ops     []string
}

func (s *lifecycleTrackingSink) Name() string { return s.name }
func (s *lifecycleTrackingSink) WriteEvent(context.Context, []byte, *collectorevent.Event) error {
	return nil
}
func (s *lifecycleTrackingSink) Flush(context.Context) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.flushed++
	s.ops = append(s.ops, "flush")
	return nil
}
func (s *lifecycleTrackingSink) Close(context.Context) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.closed++
	s.ops = append(s.ops, "close")
	return nil
}
func (s *lifecycleTrackingSink) counts() (int, int) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.flushed, s.closed
}

func TestShutdownCollectorFlushesAndClosesHybridQueueSink(t *testing.T) {
	primary := &lifecycleTrackingSink{name: "primary"}
	hybrid := &lifecycleTrackingSink{name: "hybrid"}
	secondary := &lifecycleTrackingSink{name: "secondary"}
	fallback := &lifecycleTrackingSink{name: "fallback"}

	cfg := testCollectorConfig()
	cfg.reliabilityMode = "hybrid"
	cfg.shutdownTimeout = 2 * time.Second

	state := &collectorState{
		cfg:             cfg,
		ingestSink:      primary,
		hybridQueueSink: hybrid,
		secondarySinks:  []namedSink{{Name: "sec", Sink: secondary}},
		fallbackSink:    &namedSink{Name: "fb", Sink: fallback},
	}

	shutdownCollector(&http.Server{}, nil, state, nil, cfg, nil, &sync.WaitGroup{})

	for _, tc := range []struct {
		name string
		sink *lifecycleTrackingSink
	}{
		{"primary", primary},
		{"hybrid", hybrid},
		{"secondary", secondary},
		{"fallback", fallback},
	} {
		flushed, closed := tc.sink.counts()
		if flushed != 1 || closed != 1 {
			t.Fatalf("%s sink: flushed=%d closed=%d, want 1 and 1", tc.name, flushed, closed)
		}
	}
}

var (
	lifecycleSQLDriverOnce sync.Once
	lifecycleSQLMu         sync.Mutex
	lifecycleSQLHandlers   = map[string]*lifecycleSQLRecorder{}
)

type lifecycleSQLRecorder struct {
	mu                sync.Mutex
	events            []string
	deleteStarted     chan struct{}
	deleteStartedOnce sync.Once
	deleteCanceled    atomic.Bool
}

func (r *lifecycleSQLRecorder) record(ev string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.events = append(r.events, ev)
}

func (r *lifecycleSQLRecorder) snapshot() []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]string(nil), r.events...)
}

type lifecycleSQLDriver struct{}
type lifecycleSQLConn struct {
	rec *lifecycleSQLRecorder
}

func (lifecycleSQLDriver) Open(dsn string) (driver.Conn, error) {
	lifecycleSQLMu.Lock()
	rec := lifecycleSQLHandlers[dsn]
	lifecycleSQLMu.Unlock()
	if rec == nil {
		return nil, errors.New("unknown recorder dsn")
	}
	return &lifecycleSQLConn{rec: rec}, nil
}

func (*lifecycleSQLConn) Prepare(string) (driver.Stmt, error) {
	return nil, errors.New("not implemented")
}
func (*lifecycleSQLConn) Close() error              { return nil }
func (*lifecycleSQLConn) Begin() (driver.Tx, error) { return nil, errors.New("not implemented") }

func (c *lifecycleSQLConn) ExecContext(ctx context.Context, query string, _ []driver.NamedValue) (driver.Result, error) {
	trimmed := strings.TrimSpace(query)
	if strings.HasPrefix(strings.ToUpper(trimmed), "DELETE") {
		c.rec.record("delete_start")
		c.rec.deleteStartedOnce.Do(func() {
			close(c.rec.deleteStarted)
		})
		<-ctx.Done()
		c.rec.deleteCanceled.Store(true)
		c.rec.record("delete_canceled")
		return nil, ctx.Err()
	}
	if strings.EqualFold(trimmed, "CHECKPOINT") {
		c.rec.record("checkpoint")
		return driver.RowsAffected(0), nil
	}
	c.rec.record(trimmed)
	return driver.RowsAffected(0), nil
}

func openLifecycleRecordingDB(t *testing.T, name string) (*sql.DB, *lifecycleSQLRecorder) {
	t.Helper()
	lifecycleSQLDriverOnce.Do(func() {
		sql.Register("loza_lifecycle_recording", lifecycleSQLDriver{})
	})
	rec := &lifecycleSQLRecorder{
		deleteStarted: make(chan struct{}),
	}
	lifecycleSQLMu.Lock()
	lifecycleSQLHandlers[name] = rec
	lifecycleSQLMu.Unlock()
	t.Cleanup(func() {
		lifecycleSQLMu.Lock()
		delete(lifecycleSQLHandlers, name)
		lifecycleSQLMu.Unlock()
	})

	db, err := sql.Open("loza_lifecycle_recording", name)
	if err != nil {
		t.Fatalf("open recording db: %v", err)
	}
	t.Cleanup(func() { _ = db.Close() })
	return db, rec
}

func TestShutdownCollectorAwaitsSchedulersAndRetentionBeforeCheckpoint(t *testing.T) {
	db, rec := openLifecycleRecordingDB(t, t.Name())

	cfg := testCollectorConfig()
	cfg.shutdownTimeout = 3 * time.Second
	cfg.duckDBCheckpointOnStop = true
	cfg.retentionEnabled = true
	cfg.retentionDays = 7
	cfg.duckDBTable = "events"

	state := &collectorState{
		cfg:               cfg,
		queryDB:           db,
		retentionInterval: 5 * time.Millisecond,
	}
	state.initRetention()

	select {
	case <-rec.deleteStarted:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for retention DELETE to start")
	}

	schedulersStop := make(chan struct{})
	var schedWG sync.WaitGroup
	schedWG.Add(1)
	go func() {
		defer schedWG.Done()
		<-schedulersStop
		time.Sleep(25 * time.Millisecond)
		rec.record("scheduler_exited")
	}()

	shutdownCollector(&http.Server{}, nil, state, db, cfg, schedulersStop, &schedWG)

	if !rec.deleteCanceled.Load() {
		t.Fatal("expected active retention DELETE query to be canceled on shutdown")
	}

	events := rec.snapshot()
	var schedIdx, deleteCancelIdx, checkpointIdx = -1, -1, -1
	for i, ev := range events {
		switch ev {
		case "scheduler_exited":
			schedIdx = i
		case "delete_canceled":
			deleteCancelIdx = i
		case "checkpoint":
			checkpointIdx = i
		}
	}
	if schedIdx == -1 || deleteCancelIdx == -1 || checkpointIdx == -1 {
		t.Fatalf("missing expected lifecycle events: %v", events)
	}
	if schedIdx >= checkpointIdx {
		t.Fatalf("expected scheduler_exited before checkpoint, got events=%v", events)
	}
	if deleteCancelIdx >= checkpointIdx {
		t.Fatalf("expected delete_canceled before checkpoint, got events=%v", events)
	}
}

func TestShutdownCollectorRespectsTimeoutForHungScheduler(t *testing.T) {
	cfg := testCollectorConfig()
	cfg.shutdownTimeout = 80 * time.Millisecond
	cfg.duckDBCheckpointOnStop = false

	state := &collectorState{cfg: cfg}
	schedulersStop := make(chan struct{})
	var schedWG sync.WaitGroup
	release := make(chan struct{})
	t.Cleanup(func() { close(release) })

	schedWG.Add(1)
	go func() {
		defer schedWG.Done()
		<-release
	}()

	start := time.Now()
	shutdownCollector(&http.Server{}, nil, state, nil, cfg, schedulersStop, &schedWG)
	elapsed := time.Since(start)
	if elapsed < 50*time.Millisecond || elapsed > time.Second {
		t.Fatalf("shutdownCollector elapsed = %v, expected near shutdownTimeout %v", elapsed, cfg.shutdownTimeout)
	}
}

func TestRunCollectorEarlyErrorCleansUpResources(t *testing.T) {
	t.Run("duckdb mode with fanout, schedulers, dedupeStore, auth caches, and retentionWorker", func(t *testing.T) {
		mr := miniredis.RunT(t)
		tmpDir := t.TempDir()
		cfg := testCollectorConfig()
		cfg.duckDBPath = filepath.Join(tmpDir, "early-err.duckdb")
		cfg.duckDBCheckpointIntvl = 5 * time.Millisecond
		cfg.duckDBExportEnabled = false
		cfg.duckDBWriterLoop = true
		cfg.duckDBUseAppender = false
		cfg.reliabilityMode = "direct"
		cfg.retentionEnabled = true
		cfg.retentionDays = 7
		cfg.dedupeBackend = "redis"
		cfg.dedupeRedisAddr = mr.Addr()
		cfg.authEnabled = true
		cfg.authServerSecret = "test-secret-for-early-cleanup"
		cfg.apiKey = "lz_sec_live_early01_secretvalue1234567890"
		cfg.authCacheTTL = time.Minute
		cfg.authNegativeCacheTTL = time.Minute
		cfg.lqlEnabled = false
		cfg.shutdownTimeout = 2 * time.Second
		cfg.fanoutOutputs = []fanout.Output{
			{
				Name:       "sec-duckdb",
				Role:       fanout.RoleSecondary,
				SinkType:   fanout.SinkDuckDB,
				Enabled:    true,
				DuckDBPath: filepath.Join(tmpDir, "fanout-sec.duckdb"),
			},
		}
		// Trigger a synchronous early return in configureHTTPServerTLS AFTER db,
		// sinks, fanout sinks, schedulers, dedupeStore, auth caches, processor,
		// reliability, and retentionWorker have all been initialized.
		cfg.serverConfig.HTTP.TLSEnabled = true
		cfg.serverConfig.HTTP.TLSClientCAFile = filepath.Join(tmpDir, "missing-ca.pem")

		beforeConns := mr.CurrentConnectionCount()
		beforeGoroutines := runtime.NumGoroutine()
		err := runCollector(cfg)
		if err == nil || !strings.Contains(err.Error(), "read http client ca") {
			t.Fatalf("expected early TLS CA error from runCollector, got: %v", err)
		}

		deadline := time.Now().Add(2 * time.Second)
		for time.Now().Before(deadline) {
			runtime.Gosched()
			if mr.CurrentConnectionCount() <= beforeConns && runtime.NumGoroutine() <= beforeGoroutines+2 {
				return
			}
			time.Sleep(20 * time.Millisecond)
		}
		t.Fatalf(
			"resources leaked after runCollector early error: redisConns=%d (want <=%d), goroutines=%d (before=%d)",
			mr.CurrentConnectionCount(), beforeConns, runtime.NumGoroutine(), beforeGoroutines,
		)
	})

	t.Run("queue mode closes eventbus on early error", func(t *testing.T) {
		tmpDir := t.TempDir()
		cfg := testCollectorConfig()
		cfg.reliabilityMode = "queue"
		cfg.eventBusType = "memory"
		cfg.lqlEnabled = false
		cfg.shutdownTimeout = 2 * time.Second
		cfg.serverConfig.HTTP.TLSEnabled = true
		cfg.serverConfig.HTTP.TLSClientCAFile = filepath.Join(tmpDir, "missing-ca.pem")

		beforeGoroutines := runtime.NumGoroutine()
		err := runCollector(cfg)
		if err == nil || !strings.Contains(err.Error(), "read http client ca") {
			t.Fatalf("expected early TLS CA error in queue mode, got: %v", err)
		}

		deadline := time.Now().Add(2 * time.Second)
		for time.Now().Before(deadline) {
			runtime.Gosched()
			if runtime.NumGoroutine() <= beforeGoroutines+2 {
				return
			}
			time.Sleep(20 * time.Millisecond)
		}
		t.Fatalf("goroutines leaked after queue-mode early error: before=%d after=%d", beforeGoroutines, runtime.NumGoroutine())
	})
}

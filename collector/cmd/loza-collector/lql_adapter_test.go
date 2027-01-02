package main

import (
	"bufio"
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"go/ast"
	"go/parser"
	"go/token"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/ClickHouse/clickhouse-go/v2"
	chdriver "github.com/ClickHouse/clickhouse-go/v2/lib/driver"
	"github.com/astraive/loza/collector/internal/database"
	_ "github.com/marcboeker/go-duckdb"
)

func requireLQLBinary() bool {
	switch strings.ToLower(strings.TrimSpace(os.Getenv("LOZA_REQUIRE_LQL_BINARY"))) {
	case "1", "true", "yes":
		return true
	default:
		return false
	}
}

func findTestLQLBinary() (string, bool) {
	if binary := strings.TrimSpace(os.Getenv("LOZA_LQL_BINARY")); binary != "" {
		if info, err := os.Stat(binary); err == nil && !info.IsDir() {
			return binary, true
		}
		return "", false
	}
	names := []string{"lql", "lql.exe"}
	if runtime.GOOS == "windows" {
		names = []string{"lql.exe", "lql"}
	}
	roots := []string{
		filepath.Join("..", "..", "..", "..", "lql", "target", "release"),
		filepath.Join("..", "..", "..", "..", "lql", "target", "debug"),
		filepath.Join("..", "..", "..", "lql", "target", "release"),
		filepath.Join("..", "..", "..", "lql", "target", "debug"),
	}
	for _, dir := range roots {
		for _, name := range names {
			candidate := filepath.Join(dir, name)
			if info, err := os.Stat(candidate); err == nil && !info.IsDir() {
				return candidate, true
			}
		}
	}
	if path, err := exec.LookPath("lql"); err == nil {
		return path, true
	}
	return "", false
}

func testLQLBinary(t *testing.T) string {
	t.Helper()
	if binary, ok := findTestLQLBinary(); ok {
		return binary
	}
	if binary := strings.TrimSpace(os.Getenv("LOZA_LQL_BINARY")); binary != "" {
		t.Fatalf("LOZA_LQL_BINARY=%q does not exist or is not a file", binary)
	}
	if requireLQLBinary() {
		t.Fatal("LQL binary unavailable and LOZA_REQUIRE_LQL_BINARY is enabled; set LOZA_LQL_BINARY or build ../lql")
	}
	t.Skip("LQL binary unavailable")
	return ""
}

func shippedCollectorDefaults(tb testing.TB) fileConfig {
	tb.Helper()
	path, err := filepath.Abs(filepath.Join("..", "..", "loza-collector.defaults.yaml"))
	if err != nil {
		tb.Fatalf("resolve shipped collector defaults: %v", err)
	}
	tb.Setenv("LOZA_COLLECTOR_DEFAULTS", path)
	defaults, err := defaultFileConfig()
	if err != nil {
		tb.Fatalf("load shipped collector defaults: %v", err)
	}
	return defaults
}

func testLQLConfig(tb testing.TB, binary string) collectorConfig {
	tb.Helper()
	defaults := shippedCollectorDefaults(tb)
	tb.Setenv(lqlMockCompilerVersionEnv, defaults.LQL.ExpectedCompilerVersion)
	return collectorConfig{
		lqlBinary:           binary,
		lqlExpectedProtocol: defaults.LQL.ExpectedProtocolVersion,
		lqlExpectedCompiler: defaults.LQL.ExpectedCompilerVersion,
		lqlExpectedLanguage: defaults.LQL.ExpectedLanguageVersion,
		lqlStartupTimeout:   defaults.LQL.StartupTimeout,
		lqlCompileTimeout:   defaults.LQL.CompileTimeout,
		lqlMaxConcurrent:    defaults.LQL.MaxConcurrentRequests,
		duckDBTable:         defaults.DuckDB.Table,
		duckDBStoreRaw:      defaults.DuckDB.StoreRaw,
		duckDBRawColumn:     defaults.DuckDB.RawColumn,
		duckDBSchema:        defaults.DuckDB.Schema,
		duckDBColumnTypes:   defaults.DuckDB.ColumnTypes,
	}
}

func TestBundledLQLCompilerVersionMatchesDockerfileDefault(t *testing.T) {
	defaults := shippedCollectorDefaults(t)
	dockerfile, err := os.ReadFile(filepath.Join("..", "..", "Dockerfile"))
	if err != nil {
		t.Fatalf("read collector Dockerfile: %v", err)
	}
	const prefix = "ARG LQL_VERSION="
	dockerVersion := ""
	for _, line := range strings.Split(string(dockerfile), "\n") {
		line = strings.TrimSpace(line)
		if strings.HasPrefix(line, prefix) {
			dockerVersion = strings.TrimSpace(strings.TrimPrefix(line, prefix))
			break
		}
	}
	if dockerVersion == "" {
		t.Fatal("collector Dockerfile does not declare a default LQL version")
	}
	if got := defaults.LQL.ExpectedCompilerVersion; got != dockerVersion {
		t.Fatalf("bundled defaults expect LQL %q, Dockerfile selects %q", got, dockerVersion)
	}
}

func TestLQLStdioCompilerAcceptsBundledDefaults(t *testing.T) {
	t.Setenv(lqlMockServerEnv, "1")
	binary, err := filepath.Abs(os.Args[0])
	if err != nil {
		t.Fatal(err)
	}
	compiler, err := newLQLStdioCompiler(context.Background(), testLQLConfig(t, binary))
	if err != nil {
		t.Fatalf("constructor rejected the shipped LQL defaults: %v", err)
	}
	if len(compiler.workers) != 4 {
		t.Fatalf("expected 4 default LQL stdio workers, got %d", len(compiler.workers))
	}
	defer compiler.Close(context.Background())
}

func TestLQLStdioCompilerRejectsMismatchedExpectedCompiler(t *testing.T) {
	t.Setenv(lqlMockServerEnv, "1")
	binary, err := filepath.Abs(os.Args[0])
	if err != nil {
		t.Fatal(err)
	}
	cfg := testLQLConfig(t, binary)
	cfg.lqlExpectedCompiler += "-mismatch"
	_, err = newLQLStdioCompiler(context.Background(), cfg)
	if err == nil || !strings.Contains(err.Error(), "version mismatch") {
		t.Fatalf("expected mismatched compiler version to be rejected, got %v", err)
	}
}

func TestLQLStdioCompilerValidatesMaxConcurrentRequests(t *testing.T) {
	_, err := newLQLStdioCompiler(context.Background(), collectorConfig{
		lqlBinary:        "lql",
		lqlMaxConcurrent: -1,
	})
	if err == nil || !strings.Contains(err.Error(), "must be >= 1") {
		t.Fatalf("expected negative max_concurrent_requests error, got %v", err)
	}
	_, err = newLQLStdioCompiler(context.Background(), collectorConfig{
		lqlBinary:        "lql",
		lqlMaxConcurrent: maxLQLConcurrentRequests + 1,
	})
	if err == nil || !strings.Contains(err.Error(), "must be <=") {
		t.Fatalf("expected excessive max_concurrent_requests error, got %v", err)
	}
}

func TestLQLStdioCompilerCompilesInParallel(t *testing.T) {
	const workers = 4
	compiler := newMockLQLStdioCompilerWithConcurrency(t, workers)

	const delayMS = 150
	start := time.Now()
	var wg sync.WaitGroup
	errs := make(chan error, workers)
	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			query := fmt.Sprintf("__delay__:%d", delayMS)
			plan, err := compiler.Compile(context.Background(), LQLCompileRequest{
				Source: query,
				Target: "duckdb",
				Limit:  10,
			})
			if err != nil {
				errs <- fmt.Errorf("worker %d compile failed: %w", idx, err)
				return
			}
			if want := "SELECT '" + query + "'"; plan.SQL != want {
				errs <- fmt.Errorf("worker %d got SQL %q, want %q", idx, plan.SQL, want)
			}
		}(i)
	}
	wg.Wait()
	elapsed := time.Since(start)
	close(errs)
	for err := range errs {
		t.Fatal(err)
	}
	// Serial execution would take at least 4 * 150ms = 600ms.
	if elapsed >= time.Duration(workers-1)*delayMS*time.Millisecond {
		t.Fatalf("expected %d concurrent compiles to run in parallel (<%dms), took %v", workers, (workers-1)*delayMS, elapsed)
	}

	// Verify caller context cancellation while all workers are busy returns
	// ctx.Err() immediately without disturbing any worker.
	busyDone := make(chan struct{})
	var busyWG sync.WaitGroup
	for i := 0; i < workers; i++ {
		busyWG.Add(1)
		go func() {
			defer busyWG.Done()
			_, _ = compiler.Compile(context.Background(), LQLCompileRequest{
				Source: "__delay__:200",
				Target: "duckdb",
				Limit:  10,
			})
		}()
	}
	go func() {
		busyWG.Wait()
		close(busyDone)
	}()

	// Wait briefly so all workers are checked out.
	time.Sleep(40 * time.Millisecond)
	waitCtx, cancelWait := context.WithTimeout(context.Background(), 30*time.Millisecond)
	defer cancelWait()
	_, err := compiler.Compile(waitCtx, LQLCompileRequest{
		Source: "should-cancel",
		Target: "duckdb",
		Limit:  10,
	})
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("expected context.DeadlineExceeded while pool is busy, got %v", err)
	}
	<-busyDone

	// All workers should still be healthy with zero restart failures.
	for i, w := range compiler.workers {
		w.mu.Lock()
		failures := w.restartFailures
		cmd := w.cmd
		w.mu.Unlock()
		if cmd == nil || failures != 0 {
			t.Fatalf("worker %d disturbed by caller cancel: cmd=%v restartFailures=%d", i, cmd, failures)
		}
	}
}

func TestLQLStdioCompilerIsolatesWorkerFaults(t *testing.T) {
	compiler := newMockLQLStdioCompilerWithConcurrency(t, 2)

	// Record initial PIDs of both workers.
	initialPIDs := make([]int, len(compiler.workers))
	for i, w := range compiler.workers {
		w.mu.Lock()
		initialPIDs[i] = w.cmd.Process.Pid
		w.mu.Unlock()
	}

	// Crash one worker while simultaneously compiling a healthy query on the
	// other worker.
	var wg sync.WaitGroup
	var crashErr, healthyErr error
	var healthyPlan ParameterizedPlan

	// Hold one worker busy with a short delay so the crash deterministically
	// hits the other worker.
	wg.Add(2)
	go func() {
		defer wg.Done()
		healthyPlan, healthyErr = compiler.Compile(context.Background(), LQLCompileRequest{
			Source: "__delay__:100",
			Target: "duckdb",
			Limit:  10,
		})
	}()
	go func() {
		defer wg.Done()
		time.Sleep(20 * time.Millisecond)
		_, crashErr = compiler.Compile(context.Background(), LQLCompileRequest{
			Source: "__crash__",
			Target: "duckdb",
			Limit:  10,
		})
	}()
	wg.Wait()

	if crashErr == nil {
		t.Fatal("expected crashing request to fail")
	}
	if healthyErr != nil {
		t.Fatalf("expected healthy worker to succeed during peer crash, got %v", healthyErr)
	}
	if healthyPlan.SQL != "SELECT '__delay__:100'" {
		t.Fatalf("unexpected healthy plan SQL: %q", healthyPlan.SQL)
	}

	aliveUnchanged := 0
	killedWithBackoff := 0
	for i, w := range compiler.workers {
		w.mu.Lock()
		cmd := w.cmd
		failures := w.restartFailures
		w.mu.Unlock()
		if cmd != nil && cmd.Process != nil && cmd.Process.Pid == initialPIDs[i] && failures == 0 {
			aliveUnchanged++
		} else if cmd == nil && failures == 1 {
			killedWithBackoff++
		}
	}
	if aliveUnchanged != 1 || killedWithBackoff != 1 {
		t.Fatalf("expected 1 unchanged healthy worker and 1 killed worker with backoff, got aliveUnchanged=%d killedWithBackoff=%d",
			aliveUnchanged, killedWithBackoff)
	}
}

func TestLQLStdioCompilerCloseUnblocksInFlightCompile(t *testing.T) {
	compiler := newMockLQLStdioCompilerWithConcurrency(t, 2)

	errCh := make(chan error, 1)
	go func() {
		_, err := compiler.Compile(context.Background(), LQLCompileRequest{
			Source: "__delay__:2000",
			Target: "duckdb",
			Limit:  10,
		})
		errCh <- err
	}()

	// Give the goroutine time to check out a worker and write the request.
	time.Sleep(50 * time.Millisecond)

	closeStart := time.Now()
	_ = compiler.Close(context.Background())

	select {
	case err := <-errCh:
		if err == nil {
			t.Fatal("expected in-flight Compile to fail when compiler is closed")
		}
	case <-time.After(1 * time.Second):
		t.Fatal("in-flight Compile did not unblock after Close")
	}
	if elapsed := time.Since(closeStart); elapsed > time.Second {
		t.Fatalf("Close took too long to unblock in-flight Compile: %v", elapsed)
	}

	// Subsequent Compile calls must fail immediately.
	if _, err := compiler.Compile(context.Background(), LQLCompileRequest{
		Source: "after-close",
		Target: "duckdb",
		Limit:  10,
	}); err == nil {
		t.Fatal("expected Compile after Close to fail")
	}
}

// TestNoDeadEscapeLQLStringHelper guards issue #481 (MASS-0109): escapeLQLString
// was declared in lql_adapter.go but never referenced anywhere in the collector
// tree. Assert the unused helper stays removed so it cannot silently reappear.
func TestNoDeadEscapeLQLStringHelper(t *testing.T) {
	const dead = "escapeLQLString"
	entries, err := os.ReadDir(".")
	if err != nil {
		t.Fatal(err)
	}
	for _, entry := range entries {
		if entry.IsDir() || !strings.HasSuffix(entry.Name(), ".go") {
			continue
		}
		fset := token.NewFileSet()
		file, err := parser.ParseFile(fset, entry.Name(), nil, 0)
		if err != nil {
			t.Fatalf("parse %s: %v", entry.Name(), err)
		}
		for _, decl := range file.Decls {
			if fn, ok := decl.(*ast.FuncDecl); ok && fn.Name.Name == dead {
				t.Fatalf("%s reintroduces dead helper %s", entry.Name(), dead)
			}
		}
	}
}

func TestLQLStdioCompilerHandshakeAndScope(t *testing.T) {
	cfg := testLQLConfig(t, testLQLBinary(t))
	compiler, err := newLQLStdioCompiler(context.Background(), cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer compiler.Close(context.Background())
	schemaDoc, err := buildLQLSchemaDocument(lqlSchemaInput{
		Backend:    "duckdb",
		Table:      "events",
		EncryptRaw: true,
		Schema:     map[string]string{"level": "level"},
	})
	if err != nil {
		t.Fatal(err)
	}
	plan, err := compiler.Compile(context.Background(), LQLCompileRequest{
		Source: "from events | where level = \"error\"", Target: "duckdb", Limit: 10,
		Schema: schemaDoc,
		Scope:  LQLScope{Collector: "acme", Environment: "prod"},
	})
	if err != nil {
		t.Fatal(err)
	}
	if plan.SQL == "" || len(plan.Args) == 0 {
		t.Fatalf("expected parameterized plan, got %#v", plan)
	}
	if len(plan.Args) < 3 {
		t.Fatalf("expected query, scope, and limit bindings, got %#v", plan.Args)
	}
	db, err := sql.Open("duckdb", ":memory:")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	defaults := shippedCollectorDefaults(t)
	schemaCfg := collectorConfig{
		duckDBTable:       defaults.DuckDB.Table,
		duckDBStoreRaw:    defaults.DuckDB.StoreRaw,
		duckDBRawColumn:   defaults.DuckDB.RawColumn,
		duckDBSchema:      defaults.DuckDB.Schema,
		duckDBColumnTypes: defaults.DuckDB.ColumnTypes,
	}
	if err := ensureSchema(db, schemaCfg); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(
		`INSERT INTO events (level, collector, environment, raw) VALUES
			('error', 'acme', 'prod', '{"level":"error","collector":"acme","environment":"prod"}'),
			('info', 'acme', 'prod', '{"level":"info","collector":"acme","environment":"prod"}'),
			('error', 'other', 'prod', '{"level":"error","collector":"other","environment":"prod"}')`,
	); err != nil {
		t.Fatal(err)
	}
	rows, err := db.Query(plan.SQL, plan.Args...)
	if err != nil {
		t.Fatalf("execute compiled plan: %v\nSQL: %s\nargs: %#v", err, plan.SQL, plan.Args)
	}
	defer rows.Close()
	count := 0
	for rows.Next() {
		count++
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	if count != 1 {
		t.Fatalf("expected one scoped error event, got %d", count)
	}
}

func TestLQLStdioCompilerRestartsAfterProcessLoss(t *testing.T) {
	cfg := testLQLConfig(t, testLQLBinary(t))
	cfg.lqlMaxConcurrent = 1
	compiler, err := newLQLStdioCompiler(context.Background(), cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer compiler.Close(context.Background())

	worker := compiler.workers[0]
	worker.mu.Lock()
	previousPID := worker.cmd.Process.Pid
	_ = worker.killLocked()
	worker.mu.Unlock()

	plan, err := compiler.Compile(context.Background(), LQLCompileRequest{
		Source: "from events | take 1",
		Target: "duckdb",
		Limit:  1,
	})
	if err != nil {
		t.Fatalf("compile after subprocess loss: %v", err)
	}
	if plan.SQL == "" {
		t.Fatal("restarted compiler returned an empty plan")
	}
	worker.mu.Lock()
	newCmd := worker.cmd
	worker.mu.Unlock()
	if newCmd == nil || newCmd.Process == nil || newCmd.Process.Pid == previousPID {
		t.Fatalf("compiler process was not replaced: old pid=%d", previousPID)
	}
}

func TestLQLStdioCompilerBacksOffFailedRestarts(t *testing.T) {
	binary := testLQLBinary(t)
	cfg := testLQLConfig(t, binary)
	cfg.lqlMaxConcurrent = 1
	compiler, err := newLQLStdioCompiler(context.Background(), cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer compiler.Close(context.Background())

	worker := compiler.workers[0]
	worker.mu.Lock()
	_ = worker.killLocked()
	worker.binary = filepath.Join(t.TempDir(), "missing-lql")
	worker.mu.Unlock()

	request := LQLCompileRequest{Source: "from events | take 1", Target: "duckdb", Limit: 1}
	if _, err := compiler.Compile(context.Background(), request); err == nil {
		t.Fatal("expected failed compiler restart")
	}

	worker.mu.Lock()
	worker.binary = binary
	worker.mu.Unlock()
	if _, err := compiler.Compile(context.Background(), request); err == nil {
		t.Fatal("expected restart backoff after a failed launch")
	}

	time.Sleep(150 * time.Millisecond)
	if _, err := compiler.Compile(context.Background(), request); err != nil {
		t.Fatalf("compile after restart backoff: %v", err)
	}
}

// discardWriteCloser stands in for the compiler's stdin in requestLocked tests.
type discardWriteCloser struct{}

func (discardWriteCloser) Write(p []byte) (int, error) { return len(p), nil }
func (discardWriteCloser) Close() error                { return nil }

type responseWriteCloser struct {
	writer   *io.PipeWriter
	response string
}

func (w responseWriteCloser) Write(p []byte) (int, error) {
	if _, err := io.WriteString(w.writer, w.response); err != nil {
		return 0, err
	}
	return len(p), nil
}

func (w responseWriteCloser) Close() error { return w.writer.Close() }

// signalingReader reports the first Read call and can be held open with gate.
// It lets a test observe which pipe a reader goroutine actually attached to.
type signalingReader struct {
	called chan struct{}
	gate   chan struct{}
	line   string
	once   sync.Once
}

func (r *signalingReader) Read(p []byte) (int, error) {
	r.once.Do(func() { close(r.called) })
	if r.gate != nil {
		<-r.gate
	}
	if r.line == "" {
		return 0, io.EOF
	}
	n := copy(p, r.line)
	r.line = ""
	return n, nil
}

// TestRequestLockedRejectsMismatchedResponseID guards the response-id check:
// a reply belonging to another (for example, stale) request must not satisfy
// the in-flight one.
func TestRequestLockedRejectsMismatchedResponseID(t *testing.T) {
	reader, writer := io.Pipe()
	worker := &lqlStdioWorker{
		stdin:    responseWriteCloser{writer: writer, response: "{\"id\":999,\"result\":{\"stale\":true}}\n"},
		stdout:   bufio.NewReader(reader),
		protocol: 1,
		language: "0.1",
	}
	worker.mu.Lock()
	worker.startReaderLocked()
	worker.mu.Unlock()
	defer func() {
		_ = writer.Close()
		<-worker.readerDone
	}()
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if _, err := worker.requestLocked(ctx, "compile", map[string]any{}); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("expected mismatched response to be ignored until the request deadline, got %v", err)
	}
}

// TestRequestLockedBindsReaderBeforeTimeout reproduces the reported race: a
// request that times out must leave its reader goroutine attached to the
// process it started with, so a restart's new stdout is never consumed by the
// abandoned goroutine. Running on one P keeps the goroutine from being
// scheduled until after the simulated restart swaps w.stdout.
func TestRequestLockedBindsReaderBeforeTimeout(t *testing.T) {
	previous := runtime.GOMAXPROCS(1)
	defer runtime.GOMAXPROCS(previous)

	for attempt := 0; attempt < 8; attempt++ {
		oldSource := &signalingReader{
			called: make(chan struct{}),
			gate:   make(chan struct{}),
			line:   `{"id":1,"result":{}}` + "\n",
		}
		newSource := &signalingReader{
			called: make(chan struct{}),
			line:   `{"id":1,"result":{"other":true}}` + "\n",
		}
		worker := &lqlStdioWorker{
			stdin:    discardWriteCloser{},
			stdout:   bufio.NewReader(oldSource),
			protocol: 1,
			language: "0.1",
		}
		worker.mu.Lock()
		worker.startReaderLocked()
		worker.mu.Unlock()
		ctx, cancel := context.WithCancel(context.Background())
		cancel() // make the request return through ctx.Done() immediately

		if _, err := worker.requestLocked(ctx, "compile", nil); !errors.Is(err, context.Canceled) {
			close(oldSource.gate)
			t.Fatalf("attempt %d: expected cancellation, got %v", attempt, err)
		}

		// Simulate killLocked/startLocked installing a new process's stdout.
		worker.stdout = bufio.NewReader(newSource)

		select {
		case <-newSource.called:
			close(oldSource.gate)
			t.Fatalf("attempt %d: timed-out reader goroutine consumed the replacement stdout", attempt)
		case <-oldSource.called:
			close(oldSource.gate)
		case <-time.After(2 * time.Second):
			close(oldSource.gate)
			t.Fatalf("attempt %d: reader goroutine did not start", attempt)
		}
	}
}

// lqlRecordingWriter captures the request frame without requiring the external
// lql binary, so reply correlation can be tested in isolation.
type lqlRecordingWriter struct {
	buf      *bytes.Buffer
	response responseWriteCloser
}

func (w lqlRecordingWriter) Write(p []byte) (int, error) {
	n, err := w.buf.Write(p)
	if err != nil {
		return n, err
	}
	if _, err := w.response.Write(p); err != nil {
		return 0, err
	}
	return n, nil
}

func (w lqlRecordingWriter) Close() error { return w.response.Close() }

func newFramedTestWorker(t *testing.T, replies []string, nextID int64) (*lqlStdioWorker, *bytes.Buffer) {
	t.Helper()
	written := &bytes.Buffer{}
	framed := ""
	if len(replies) > 0 {
		framed = strings.Join(replies, "\n") + "\n"
	}
	reader, writer := io.Pipe()
	worker := &lqlStdioWorker{
		stdin:  lqlRecordingWriter{buf: written, response: responseWriteCloser{writer: writer, response: framed}},
		stdout: bufio.NewReader(reader),
		nextID: nextID,
	}
	worker.startReaderLocked()
	t.Cleanup(func() {
		_ = worker.stdin.Close()
		<-worker.readerDone
	})
	return worker, written
}

// A stale reply (from a previous request or older process) that arrives before
// the matching reply must not be returned as the current response.
func TestLQLRequestLockedCorrelatesReplyByID(t *testing.T) {
	worker, written := newFramedTestWorker(t, []string{
		`{"id":1,"result":{"marker":"stale-from-old-process"}}`,
		`{"id":41,"result":{"marker":"stale-previous-request"}}`,
		`{"id":42,"result":{"marker":"correct"}}`,
	}, 41)

	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	response, err := worker.requestLocked(ctx, "compile", map[string]any{"query": "from events"})
	if err != nil {
		t.Fatalf("requestLocked: %v", err)
	}
	var body struct {
		Marker string `json:"marker"`
	}
	if err := json.Unmarshal(response.Result, &body); err != nil {
		t.Fatalf("unmarshal result: %v", err)
	}
	if body.Marker != "correct" {
		t.Fatalf("got reply marker %q, want %q; reply was not correlated by id", body.Marker, "correct")
	}

	var sent struct {
		ID int64 `json:"id"`
	}
	if err := json.Unmarshal(written.Bytes(), &sent); err != nil {
		t.Fatalf("unmarshal request: %v", err)
	}
	if sent.ID != 42 {
		t.Fatalf("request id = %d, want 42", sent.ID)
	}
}

// When the only available reply carries a different id, the request must fail
// rather than silently accepting that reply as its own.
func TestLQLRequestLockedRejectsMismatchedReply(t *testing.T) {
	worker, _ := newFramedTestWorker(t, []string{
		`{"id":7,"result":{"marker":"stale"}}`,
	}, 41)

	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	_, err := worker.requestLocked(ctx, "compile", map[string]any{})
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("expected mismatched-id reply to be ignored until the request deadline, got %v", err)
	}
}

const lqlMockServerEnv = "LOZA_LQL_MOCK_STDIO"
const lqlMockCompilerVersionEnv = "LOZA_LQL_MOCK_COMPILER_VERSION"
const lqlMockHandshakeCrashEnv = "LOZA_LQL_MOCK_HANDSHAKE_CRASH"

// init turns the test binary into a minimal LQL stdio subprocess when it is
// re-executed with lqlMockServerEnv set. It speaks just enough of the protocol
// for the adapter: a handshake, an immediately answered "compile" request, and
// fault-injection queries used to exercise cancellation, crashes, stderr
// capture, oversized stdout, RPC errors, and policy transmission.
func init() {
	if os.Getenv(lqlMockServerEnv) != "1" || len(os.Args) < 3 || os.Args[1] != "serve" || os.Args[2] != "--stdio" {
		return
	}
	runLQLMockStdioServer()
	os.Exit(0)
}

func runLQLMockStdioServer() {
	scanner := bufio.NewScanner(os.Stdin)
	writer := bufio.NewWriter(os.Stdout)
	var compileCount int
	for scanner.Scan() {
		var req struct {
			ID     int64  `json:"id"`
			Method string `json:"method"`
			Params struct {
				Query      string                `json:"query"`
				Target     string                `json:"target"`
				Parameters map[string]QueryValue `json:"parameters"`
				Policy     map[string]any        `json:"policy"`
				Scope      LQLScope              `json:"scope"`
			} `json:"params"`
		}
		if err := json.Unmarshal(scanner.Bytes(), &req); err != nil {
			continue
		}
		if req.Method == "compile" && strings.HasPrefix(req.Params.Query, "corrupt:") {
			_, _ = writer.WriteString("{not valid json\n")
			_ = writer.Flush()
			continue
		}
		switch req.Method {
		case "handshake":
			if os.Getenv(lqlMockHandshakeCrashEnv) == "1" {
				_, _ = io.WriteString(os.Stderr, "handshake fatal stderr diagnostic\n")
				os.Exit(2)
			}
			line, _ := json.Marshal(map[string]any{
				"id": req.ID,
				"result": map[string]any{
					"compiler_version": os.Getenv(lqlMockCompilerVersionEnv),
					"language_version": "0.1",
					"protocol_version": 1,
				},
			})
			_, _ = writer.Write(line)
			_ = writer.WriteByte('\n')
			_ = writer.Flush()
		case "slow":
			time.Sleep(300 * time.Millisecond)
			line, _ := json.Marshal(map[string]any{"id": req.ID, "result": map[string]any{"plan": lqlMockPlan("slow")}})
			_, _ = writer.Write(line)
			_ = writer.WriteByte('\n')
			_ = writer.Flush()
		default:
			switch {
			case req.Params.Query == "__crash__":
				_, _ = io.WriteString(os.Stderr, "fatal: simulated compile crash\n")
				os.Exit(2)
			case req.Params.Query == "__crash_large_stderr__":
				_, _ = io.WriteString(os.Stderr, strings.Repeat("E", 16*1024)+"\n")
				os.Exit(2)
			case req.Params.Query == "__bad_result__":
				_, _ = io.WriteString(os.Stderr, "stderr before invalid result\n")
				line, _ := json.Marshal(map[string]any{"id": req.ID, "result": "not-an-object"})
				_, _ = writer.Write(line)
				_ = writer.WriteByte('\n')
				_ = writer.Flush()
			case req.Params.Query == "__oversized_stdout__":
				prefix := `{"id":1,"result":{"pad":"`
				suffix := `"}}`
				_, _ = writer.WriteString(prefix)
				chunk := strings.Repeat("x", 64*1024)
				for written := 0; written < lqlMaxStdoutLineBytes+64*1024; written += len(chunk) {
					_, _ = writer.WriteString(chunk)
				}
				_, _ = writer.WriteString(suffix)
				_ = writer.WriteByte('\n')
				_ = writer.Flush()
			case strings.HasPrefix(req.Params.Query, "__rpc_error__:"):
				code := strings.TrimPrefix(req.Params.Query, "__rpc_error__:")
				line, _ := json.Marshal(map[string]any{
					"id": req.ID,
					"error": map[string]any{
						"code":    code,
						"message": "mock rpc error: " + code,
					},
				})
				_, _ = writer.Write(line)
				_ = writer.WriteByte('\n')
				_ = writer.Flush()
			case strings.HasPrefix(req.Params.Query, "__delay__:"):
				ms, _ := strconv.Atoi(strings.TrimPrefix(req.Params.Query, "__delay__:"))
				if ms > 0 {
					time.Sleep(time.Duration(ms) * time.Millisecond)
				}
				line, _ := json.Marshal(map[string]any{"id": req.ID, "result": map[string]any{"plan": lqlMockPlan(req.Params.Query)}})
				_, _ = writer.Write(line)
				_ = writer.WriteByte('\n')
				_ = writer.Flush()
			case req.Params.Query == "__echo_policy__":
				policyJSON, _ := json.Marshal(req.Params.Policy)
				line, _ := json.Marshal(map[string]any{
					"id": req.ID,
					"result": map[string]any{
						"plan": map[string]any{
							"sql":           "SELECT 1",
							"parameters":    []map[string]any{{"logical_type": "string", "value": string(policyJSON)}},
							"output_schema": []any{},
						},
					},
				})
				_, _ = writer.Write(line)
				_ = writer.WriteByte('\n')
				_ = writer.Flush()
			default:
				compileCount++
				if strings.HasPrefix(req.Params.Query, "slow:") {
					time.Sleep(200 * time.Millisecond)
				}
				if strings.HasPrefix(req.Params.Query, "error:") {
					line, _ := json.Marshal(map[string]any{
						"id": req.ID,
						"error": map[string]any{
							"code":    "compile_failed",
							"message": "LQL compilation failed",
							"diagnostics": []map[string]any{{
								"code":     "LQL999",
								"severity": "error",
								"message":  "mock compile error",
							}},
						},
					})
					_, _ = writer.Write(line)
					_ = writer.WriteByte('\n')
					_ = writer.Flush()
					continue
				}
				maxResultRows, _ := req.Params.Policy["max_result_rows"].(float64)
				plan := lqlMockPlan(req.Params.Query)
				plan["parameters"] = []map[string]any{
					{"logical_type": "string", "value": req.Params.Scope.Collector},
					{"logical_type": "string", "value": req.Params.Scope.Environment},
					{"logical_type": "string", "value": req.Params.Target},
					{"logical_type": "int", "value": maxResultRows},
					{"logical_type": "int", "value": float64(compileCount)},
				}
				plan["output_schema"] = []map[string]any{
					{"name": "message", "field_type": "string", "nullable": false},
				}
				line, _ := json.Marshal(map[string]any{"id": req.ID, "result": map[string]any{"plan": plan}})
				_, _ = writer.Write(line)
				_ = writer.WriteByte('\n')
				_ = writer.Flush()
			}
		}
	}
}

func lqlMockPlan(query string) map[string]any {
	return map[string]any{
		"sql":           "SELECT '" + query + "'",
		"parameters":    []any{},
		"output_schema": []any{},
	}
}

func newMockLQLStdioCompiler(t *testing.T) *lqlStdioPool {
	t.Helper()
	return newMockLQLStdioCompilerWithConcurrency(t, 1)
}

func newMockLQLStdioCompilerWithConcurrency(tb testing.TB, maxConcurrent int) *lqlStdioPool {
	tb.Helper()
	tb.Setenv(lqlMockServerEnv, "1")
	binary, err := filepath.Abs(os.Args[0])
	if err != nil {
		tb.Fatal(err)
	}
	cfg := testLQLConfig(tb, binary)
	cfg.lqlMaxConcurrent = maxConcurrent
	compiler, err := newLQLStdioCompiler(context.Background(), cfg)
	if err != nil {
		tb.Fatalf("newLQLStdioCompiler: %v", err)
	}
	tb.Cleanup(func() {
		_ = compiler.Close(context.Background())
	})
	return compiler
}

func TestLQLStdioCompilerEscalatesBackoffAcrossCompileCrashesAndResetsOnSuccess(t *testing.T) {
	compiler := newMockLQLStdioCompiler(t)
	worker := compiler.workers[0]

	crashReq := LQLCompileRequest{Source: "__crash__", Target: "duckdb", Limit: 10}
	_, err := compiler.Compile(context.Background(), crashReq)
	if err == nil {
		t.Fatal("expected first crash to fail")
	}
	if !strings.Contains(err.Error(), "fatal: simulated compile crash") {
		t.Fatalf("expected captured stderr in crash error, got %v", err)
	}

	worker.mu.Lock()
	failuresAfterFirst := worker.restartFailures
	backoffAfterFirst := time.Until(worker.restartNotBefore)
	worker.mu.Unlock()
	if failuresAfterFirst != 1 {
		t.Fatalf("restartFailures = %d, want 1", failuresAfterFirst)
	}
	if backoffAfterFirst <= 0 {
		t.Fatalf("expected active restart backoff after first crash, got %v", backoffAfterFirst)
	}

	// Immediate retry must be blocked by backoff without launching a process.
	_, err = compiler.Compile(context.Background(), crashReq)
	if err == nil || !strings.Contains(err.Error(), "restart backoff active") {
		t.Fatalf("expected restart backoff error on immediate retry, got %v", err)
	}

	// Wait past the first 100ms backoff; next call restarts, passes handshake,
	// and crashes on compile again. restartFailures must escalate to 2 (200ms).
	time.Sleep(130 * time.Millisecond)
	_, err = compiler.Compile(context.Background(), crashReq)
	if err == nil {
		t.Fatal("expected second crash to fail")
	}
	worker.mu.Lock()
	failuresAfterSecond := worker.restartFailures
	backoffAfterSecond := time.Until(worker.restartNotBefore)
	worker.mu.Unlock()
	if failuresAfterSecond != 2 {
		t.Fatalf("restartFailures after second crash = %d, want 2", failuresAfterSecond)
	}
	if backoffAfterSecond <= 100*time.Millisecond {
		t.Fatalf("expected escalated (>100ms) backoff after second crash, got %v", backoffAfterSecond)
	}

	// A decode failure also escalates backoff instead of resetting it.
	time.Sleep(230 * time.Millisecond)
	_, err = compiler.Compile(context.Background(), LQLCompileRequest{Source: "__bad_result__", Target: "duckdb", Limit: 10})
	if err == nil {
		t.Fatal("expected decode failure to return error")
	}
	if !strings.Contains(err.Error(), "stderr before invalid result") {
		t.Fatalf("expected stderr in decode error, got %v", err)
	}
	worker.mu.Lock()
	failuresAfterDecode := worker.restartFailures
	worker.mu.Unlock()
	if failuresAfterDecode != 3 {
		t.Fatalf("restartFailures after decode failure = %d, want 3", failuresAfterDecode)
	}

	// After waiting out the backoff, a healthy compile clears backoff state.
	time.Sleep(450 * time.Millisecond)
	plan, err := compiler.Compile(context.Background(), LQLCompileRequest{Source: "healthy", Target: "duckdb", Limit: 10})
	if err != nil {
		t.Fatalf("healthy compile after backoff: %v", err)
	}
	if plan.SQL != "SELECT 'healthy'" {
		t.Fatalf("unexpected plan SQL: %q", plan.SQL)
	}
	worker.mu.Lock()
	failuresAfterSuccess := worker.restartFailures
	notBeforeAfterSuccess := worker.restartNotBefore
	lastErrAfterSuccess := worker.lastRestartError
	worker.mu.Unlock()
	if failuresAfterSuccess != 0 || !notBeforeAfterSuccess.IsZero() || lastErrAfterSuccess != nil {
		t.Fatalf("expected healthy compile to reset backoff state, got failures=%d notBefore=%v lastErr=%v",
			failuresAfterSuccess, notBeforeAfterSuccess, lastErrAfterSuccess)
	}
}

func TestLQLStdioCompilerCapturesBoundedStderr(t *testing.T) {
	t.Run("boundedBuffer caps and marks truncation", func(t *testing.T) {
		buf := newBoundedBuffer(16)
		n, err := buf.Write([]byte("0123456789abcdefXYZ"))
		if err != nil || n != 19 {
			t.Fatalf("Write returned (%d, %v), want (19, nil)", n, err)
		}
		got := buf.String()
		if got != "0123456789abcdef (truncated)" {
			t.Fatalf("String() = %q, want truncated 16-byte prefix", got)
		}
	})

	t.Run("compile crash stderr is bounded", func(t *testing.T) {
		compiler := newMockLQLStdioCompiler(t)
		_, err := compiler.Compile(context.Background(), LQLCompileRequest{Source: "__crash_large_stderr__", Target: "duckdb", Limit: 10})
		if err == nil {
			t.Fatal("expected crash error")
		}
		if !strings.Contains(err.Error(), "(truncated)") {
			t.Fatalf("expected truncated marker in stderr error, got len=%d", len(err.Error()))
		}
		if len(err.Error()) > lqlMaxStderrBytes+512 {
			t.Fatalf("stderr error was not bounded: len=%d", len(err.Error()))
		}
	})

	t.Run("startup handshake crash captures stderr", func(t *testing.T) {
		t.Setenv(lqlMockServerEnv, "1")
		t.Setenv(lqlMockHandshakeCrashEnv, "1")
		binary, err := filepath.Abs(os.Args[0])
		if err != nil {
			t.Fatal(err)
		}
		_, err = newLQLStdioCompiler(context.Background(), testLQLConfig(t, binary))
		if err == nil {
			t.Fatal("expected handshake failure")
		}
		if !strings.Contains(err.Error(), "handshake fatal stderr diagnostic") {
			t.Fatalf("expected startup stderr in handshake error, got %v", err)
		}
	})
}

func TestLQLStdioCompilerRejectsOversizedStdoutLine(t *testing.T) {
	t.Run("readLineBounded enforces maxBytes", func(t *testing.T) {
		reader := bufio.NewReaderSize(strings.NewReader("12345678\n"), 16)
		line, err := readLineBounded(reader, 8)
		if err != nil || string(line) != "12345678" {
			t.Fatalf("exact-limit read = (%q, %v), want (\"12345678\", nil)", string(line), err)
		}

		oversized := bufio.NewReaderSize(strings.NewReader("123456789\n"), 16)
		if _, err := readLineBounded(oversized, 8); !errors.Is(err, errLQLLineTooLong) {
			t.Fatalf("oversized read err = %v, want errLQLLineTooLong", err)
		}
	})

	t.Run("adapter kills subprocess and escalates backoff on oversized stdout", func(t *testing.T) {
		compiler := newMockLQLStdioCompiler(t)
		_, err := compiler.Compile(context.Background(), LQLCompileRequest{Source: "__oversized_stdout__", Target: "duckdb", Limit: 10})
		if err == nil {
			t.Fatal("expected error for oversized stdout line")
		}
		var compileErr *LQLCompileError
		if !errors.As(err, &compileErr) || !compileErr.Unavailable {
			t.Fatalf("expected unavailable compile error, got %#v", err)
		}
		if !errors.Is(err, errLQLLineTooLong) {
			t.Fatalf("expected errLQLLineTooLong in error chain, got %v", err)
		}
		worker := compiler.workers[0]
		worker.mu.Lock()
		cmdAfter := worker.cmd
		failures := worker.restartFailures
		worker.mu.Unlock()
		if cmdAfter != nil {
			t.Fatal("expected subprocess to be killed after oversized stdout line")
		}
		if failures != 1 {
			t.Fatalf("restartFailures = %d, want 1", failures)
		}
	})
}

func TestLQLStdioCompilerMapsClientRPCErrorsToCompileError(t *testing.T) {
	compiler := newMockLQLStdioCompiler(t)

	clientCodes := []string{
		"line_too_long",
		"invalid_params",
		"invalid_target",
		"invalid_policy",
		"invalid_schema",
	}
	for _, code := range clientCodes {
		t.Run(code, func(t *testing.T) {
			_, err := compiler.Compile(context.Background(), LQLCompileRequest{
				Source: "__rpc_error__:" + code,
				Target: "duckdb",
				Limit:  10,
			})
			if err == nil {
				t.Fatalf("expected error for RPC code %q", code)
			}
			var compileErr *LQLCompileError
			if !errors.As(err, &compileErr) {
				t.Fatalf("expected *LQLCompileError for %q, got %T: %v", code, err, err)
			}
			if compileErr.Unavailable {
				t.Fatalf("expected client RPC error %q to have Unavailable=false (HTTP 400), got Unavailable=true", code)
			}
			if len(compileErr.Diagnostics) != 1 || compileErr.Diagnostics[0].Code != code {
				t.Fatalf("unexpected diagnostics for %q: %+v", code, compileErr.Diagnostics)
			}
		})
	}

	t.Run("non-client RPC error stays unavailable", func(t *testing.T) {
		_, err := compiler.Compile(context.Background(), LQLCompileRequest{
			Source: "__rpc_error__:method_not_found",
			Target: "duckdb",
			Limit:  10,
		})
		var compileErr *LQLCompileError
		if !errors.As(err, &compileErr) || !compileErr.Unavailable {
			t.Fatalf("expected Unavailable=true for non-client RPC error, got %#v", err)
		}
	})
}

func TestLQLStdioCompilerTransmitsPolicyLimits(t *testing.T) {
	compiler := newMockLQLStdioCompiler(t)

	plan, err := compiler.Compile(context.Background(), LQLCompileRequest{
		Source: "__echo_policy__",
		Target: "duckdb",
		Limit:  42,
	})
	if err != nil {
		t.Fatalf("Compile: %v", err)
	}
	if len(plan.Args) != 1 {
		t.Fatalf("expected 1 echoed policy arg, got %#v", plan.Args)
	}
	policyJSON, ok := plan.Args[0].(string)
	if !ok {
		t.Fatalf("expected string policy arg, got %T", plan.Args[0])
	}
	var policy struct {
		AllowedSources []string `json:"allowed_sources"`
		MaxResultRows  int      `json:"max_result_rows"`
		MaxComplexity  int      `json:"max_complexity"`
		MaxParameters  int      `json:"max_parameters"`
	}
	if err := json.Unmarshal([]byte(policyJSON), &policy); err != nil {
		t.Fatalf("unmarshal echoed policy %q: %v", policyJSON, err)
	}
	if len(policy.AllowedSources) != 1 || policy.AllowedSources[0] != "events" {
		t.Fatalf("allowed_sources = %#v, want [events]", policy.AllowedSources)
	}
	if policy.MaxResultRows != 42 {
		t.Fatalf("max_result_rows = %d, want 42", policy.MaxResultRows)
	}
	if policy.MaxComplexity != lqlDefaultMaxComplexity {
		t.Fatalf("max_complexity = %d, want %d", policy.MaxComplexity, lqlDefaultMaxComplexity)
	}
	if policy.MaxParameters != lqlDefaultMaxParameters {
		t.Fatalf("max_parameters = %d, want %d", policy.MaxParameters, lqlDefaultMaxParameters)
	}
}

// TestLQLStdioCompilerCancelThenTwoRequests verifies that cancelling one
// request cannot desync the stdio protocol: the persistent reader drains the
// stale response, and two subsequent requests each get their own response.
func TestLQLStdioCompilerCancelThenTwoRequests(t *testing.T) {
	compiler := newMockLQLStdioCompiler(t)
	worker := compiler.workers[0]

	// A single reader owns stdout for the lifetime of the subprocess.
	if got := worker.activeReaders.Load(); got != 1 {
		t.Fatalf("expected one stdout reader after handshake, got %d", got)
	}

	// Cancel a request while the mock subprocess is still producing it.
	worker.mu.Lock()
	slowCtx, cancelSlow := context.WithTimeout(context.Background(), 50*time.Millisecond)
	_, err := worker.requestLocked(slowCtx, "slow", map[string]any{"query": "cancelled"})
	worker.mu.Unlock()
	cancelSlow()
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("expected cancelled request to time out, got %v", err)
	}

	worker.pendingMu.Lock()
	pendingAfterCancel := len(worker.pending)
	worker.pendingMu.Unlock()
	if pendingAfterCancel != 0 {
		t.Fatalf("expected no pending requests after cancel, got %d", pendingAfterCancel)
	}

	// Let the stale response arrive; the reader must drain and discard it, and
	// must remain alive rather than leaking a blocked per-request goroutine.
	time.Sleep(400 * time.Millisecond)
	if got := worker.activeReaders.Load(); got != 1 {
		t.Fatalf("expected one persistent reader after cancellation, got %d", got)
	}
	worker.mu.Lock()
	readerDone := worker.readerDone
	worker.mu.Unlock()
	select {
	case <-readerDone:
		t.Fatal("stdout reader stopped after a cancelled request")
	default:
	}

	// Two follow-up requests must each receive their own response.
	for _, query := range []string{"alpha", "beta"} {
		worker.mu.Lock()
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		resp, err := worker.requestLocked(ctx, "compile", map[string]any{"query": query})
		worker.mu.Unlock()
		cancel()
		if err != nil {
			t.Fatalf("request %q after cancellation: %v", query, err)
		}
		var body struct {
			Plan struct {
				SQL string `json:"sql"`
			} `json:"plan"`
		}
		if err := json.Unmarshal(resp.Result, &body); err != nil {
			t.Fatalf("decode response for %q: %v", query, err)
		}
		if want := "SELECT '" + query + "'"; body.Plan.SQL != want {
			t.Fatalf("request %q got SQL %q, want %q (protocol desync)", query, body.Plan.SQL, want)
		}
	}
}

func TestLQLStdioPoolExecutesConcurrentCompilationsInParallel(t *testing.T) {
	t.Setenv(lqlMockServerEnv, "1")
	binary, err := filepath.Abs(os.Args[0])
	if err != nil {
		t.Fatal(err)
	}
	cfg := testLQLConfig(t, binary)
	cfg.lqlMaxConcurrent = 4
	pool, err := newLQLStdioCompiler(context.Background(), cfg)
	if err != nil {
		t.Fatalf("newLQLStdioCompiler(maxConcurrent=4): %v", err)
	}
	defer pool.Close(context.Background())

	start := time.Now()
	var wg sync.WaitGroup
	errs := make([]error, 4)
	plans := make([]ParameterizedPlan, 4)
	for i := 0; i < 4; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			query := "slow:query-" + string(rune('a'+idx))
			plans[idx], errs[idx] = pool.Compile(context.Background(), LQLCompileRequest{
				Source: query,
				Target: "duckdb",
				Limit:  10,
				Scope:  LQLScope{Collector: "tenant", Environment: "prod"},
			})
		}(i)
	}
	wg.Wait()
	elapsed := time.Since(start)

	for i, err := range errs {
		if err != nil {
			t.Fatalf("concurrent compile %d failed: %v", i, err)
		}
		wantSQL := "SELECT 'slow:query-" + string(rune('a'+i)) + "'"
		if plans[i].SQL != wantSQL {
			t.Fatalf("concurrent compile %d SQL = %q, want %q", i, plans[i].SQL, wantSQL)
		}
	}
	// 4 sequential 200ms compilations would take >= 800ms; parallel execution
	// across 4 workers completes in ~200ms.
	if elapsed >= 600*time.Millisecond {
		t.Fatalf("expected 4 concurrent compilations to run in parallel, took %v", elapsed)
	}
}

func TestLQLStdioPoolPlanCacheHitAndDefensiveCopy(t *testing.T) {
	t.Setenv(lqlMockServerEnv, "1")
	binary, err := filepath.Abs(os.Args[0])
	if err != nil {
		t.Fatal(err)
	}
	cfg := testLQLConfig(t, binary)
	cfg.lqlMaxConcurrent = 1
	pool, err := newLQLStdioCompiler(context.Background(), cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Close(context.Background())

	req := LQLCompileRequest{
		Source:     "from events | take 5",
		Target:     "duckdb",
		Limit:      5,
		Parameters: map[string]QueryValue{"level": {Type: "string", Value: "error"}},
		Scope:      LQLScope{Collector: "acme", Environment: "prod"},
	}
	first, err := pool.Compile(context.Background(), req)
	if err != nil {
		t.Fatalf("first compile: %v", err)
	}

	// Mutate caller's returned slices to verify defensive copying protects cache.
	first.Args[0] = "mutated"
	first.OutputSchema[0].Name = "mutated"

	// Kill the underlying worker so any stdio IPC would fail or restart; a cache
	// hit must succeed without touching the subprocess.
	worker := pool.workers[0]
	worker.mu.Lock()
	_ = worker.killLocked()
	worker.binary = filepath.Join(t.TempDir(), "missing-lql")
	worker.mu.Unlock()

	second, err := pool.Compile(context.Background(), req)
	if err != nil {
		t.Fatalf("expected cached compile without stdio IPC, got %v", err)
	}
	if second.Args[0] != "acme" {
		t.Fatalf("cached Args was mutated by caller: got %v, want %q", second.Args[0], "acme")
	}
	if second.OutputSchema[0].Name != "message" {
		t.Fatalf("cached OutputSchema was mutated by caller: got %q, want %q", second.OutputSchema[0].Name, "message")
	}

	// Restore worker binary and verify errors are never cached.
	worker.mu.Lock()
	worker.binary = binary
	worker.restartNotBefore = time.Time{}
	worker.mu.Unlock()

	errReq := LQLCompileRequest{
		Source: "error:bad",
		Target: "duckdb",
		Limit:  5,
		Scope:  LQLScope{Collector: "acme", Environment: "prod"},
	}
	if _, err := pool.Compile(context.Background(), errReq); err == nil {
		t.Fatal("expected compile error")
	}
	if pool.cache.Len() != 1 {
		t.Fatalf("expected compile error not to be cached, cache len = %d", pool.cache.Len())
	}
}

func TestLQLStdioPoolCacheIsolatesTenantScopeTargetLimitAndParamTypes(t *testing.T) {
	pool := newMockLQLStdioCompiler(t)
	customSchemaDoc, err := buildLQLSchemaDocument(lqlSchemaInput{
		Backend:   "clickhouse",
		Table:     "custom_events",
		RawColumn: "raw",
	})
	if err != nil {
		t.Fatalf("buildLQLSchemaDocument: %v", err)
	}

	variants := []LQLCompileRequest{
		{
			Source:     "from events | where id = $v",
			Target:     "duckdb",
			Limit:      10,
			Parameters: map[string]QueryValue{"v": {Type: "string", Value: "1"}},
			Scope:      LQLScope{Collector: "tenant-a", Environment: "prod"},
		},
		{
			Source:     "from events | where id = $v",
			Target:     "duckdb",
			Limit:      10,
			Parameters: map[string]QueryValue{"v": {Type: "string", Value: "1"}},
			Scope:      LQLScope{Collector: "tenant-b", Environment: "prod"},
		},
		{
			Source:     "from events | where id = $v",
			Target:     "duckdb",
			Limit:      10,
			Parameters: map[string]QueryValue{"v": {Type: "string", Value: "1"}},
			Scope:      LQLScope{Collector: "tenant-a", Environment: "staging"},
		},
		{
			Source:     "from events | where id = $v",
			Target:     "clickhouse",
			Limit:      10,
			Parameters: map[string]QueryValue{"v": {Type: "string", Value: "1"}},
			Scope:      LQLScope{Collector: "tenant-a", Environment: "prod"},
		},
		{
			Source:     "from events | where id = $v",
			Target:     "duckdb",
			Limit:      25,
			Parameters: map[string]QueryValue{"v": {Type: "string", Value: "1"}},
			Scope:      LQLScope{Collector: "tenant-a", Environment: "prod"},
		},
		{
			Source:     "from events | where id = $v",
			Target:     "duckdb",
			Limit:      10,
			Parameters: map[string]QueryValue{"v": {Type: "int", Value: 1}},
			Scope:      LQLScope{Collector: "tenant-a", Environment: "prod"},
		},
		{
			Source:     "from events | where id = $v",
			Target:     "clickhouse",
			Limit:      10,
			Parameters: map[string]QueryValue{"v": {Type: "string", Value: "1"}},
			Schema:     customSchemaDoc,
			Scope:      LQLScope{Collector: "tenant-a", Environment: "prod"},
		},
	}

	seenCounts := make(map[int64]bool)
	for i, req := range variants {
		plan, err := pool.Compile(context.Background(), req)
		if err != nil {
			t.Fatalf("variant %d failed: %v", i, err)
		}
		// Mock server places its monotonic compileCount in Args[4] (wrapped as
		// chdriver.NamedValue for ClickHouse targets).
		rawCount := plan.Args[4]
		if named, ok := rawCount.(chdriver.NamedValue); ok {
			rawCount = named.Value
		}
		count, ok := rawCount.(int64)
		if !ok {
			t.Fatalf("variant %d unexpected compileCount arg: %#v", i, plan.Args)
		}
		if seenCounts[count] {
			t.Fatalf("variant %d unexpectedly shared a cache entry (compileCount=%v)", i, count)
		}
		seenCounts[count] = true
	}
	if pool.cache.Len() != len(variants) {
		t.Fatalf("expected %d distinct cache entries, got %d", len(variants), pool.cache.Len())
	}
}

func TestLQLStdioPoolPreservesWarmWorkerOnCancelAndTimeout(t *testing.T) {
	pool := newMockLQLStdioCompiler(t)

	worker := pool.workers[0]
	worker.mu.Lock()
	initialPID := worker.cmd.Process.Pid
	worker.mu.Unlock()

	// Timeout a slow compilation via context deadline.
	timeoutCtx, cancel := context.WithTimeout(context.Background(), 40*time.Millisecond)
	_, err := pool.Compile(timeoutCtx, LQLCompileRequest{
		Source: "slow:timed-out",
		Target: "duckdb",
		Limit:  10,
		Scope:  LQLScope{Collector: "acme", Environment: "prod"},
	})
	cancel()
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("expected deadline exceeded, got %v", err)
	}

	worker.mu.Lock()
	pidAfterTimeout := worker.cmd.Process.Pid
	worker.mu.Unlock()
	if pidAfterTimeout != initialPID {
		t.Fatalf("worker PID changed after timeout: got %d, want %d", pidAfterTimeout, initialPID)
	}

	// Subsequent requests on the same warm worker must receive their own responses.
	for _, query := range []string{"after-timeout-1", "after-timeout-2"} {
		plan, err := pool.Compile(context.Background(), LQLCompileRequest{
			Source: query,
			Target: "duckdb",
			Limit:  10,
			Scope:  LQLScope{Collector: "acme", Environment: "prod"},
		})
		if err != nil {
			t.Fatalf("compile %q after timeout: %v", query, err)
		}
		if want := "SELECT '" + query + "'"; plan.SQL != want {
			t.Fatalf("compile %q got SQL %q, want %q", query, plan.SQL, want)
		}
	}

	worker.mu.Lock()
	finalPID := worker.cmd.Process.Pid
	worker.mu.Unlock()
	if finalPID != initialPID {
		t.Fatalf("worker PID changed across follow-up requests: got %d, want %d", finalPID, initialPID)
	}
}

func TestLQLStdioPoolRecoversCorruptedWorkerWithoutBlockingHealthyWorkers(t *testing.T) {
	t.Setenv(lqlMockServerEnv, "1")
	binary, err := filepath.Abs(os.Args[0])
	if err != nil {
		t.Fatal(err)
	}
	cfg := testLQLConfig(t, binary)
	cfg.lqlMaxConcurrent = 2
	pool, err := newLQLStdioCompiler(context.Background(), cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Close(context.Background())

	initialPIDs := make([]int, len(pool.workers))
	for i, w := range pool.workers {
		w.mu.Lock()
		initialPIDs[i] = w.cmd.Process.Pid
		w.mu.Unlock()
	}

	// Send corrupted output request to one worker.
	_, err = pool.Compile(context.Background(), LQLCompileRequest{
		Source: "corrupt:payload",
		Target: "duckdb",
		Limit:  10,
	})
	if err == nil {
		t.Fatal("expected error from corrupted worker output")
	}

	// Immediately after corruption, the healthy worker serves without waiting
	// for the corrupted worker's restart backoff.
	plan, err := pool.Compile(context.Background(), LQLCompileRequest{
		Source: "healthy-1",
		Target: "duckdb",
		Limit:  10,
	})
	if err != nil {
		t.Fatalf("compile %q on healthy worker: %v", "healthy-1", err)
	}
	if want := "SELECT 'healthy-1'"; plan.SQL != want {
		t.Fatalf("compile %q got SQL %q, want %q", "healthy-1", plan.SQL, want)
	}

	// Wait past the corrupted worker's initial 100ms restart backoff, then
	// verify subsequent requests succeed as the corrupted worker restarts.
	time.Sleep(130 * time.Millisecond)
	for _, query := range []string{"healthy-2", "healthy-3"} {
		plan, err := pool.Compile(context.Background(), LQLCompileRequest{
			Source: query,
			Target: "duckdb",
			Limit:  10,
		})
		if err != nil {
			t.Fatalf("compile %q after worker corruption: %v", query, err)
		}
		if want := "SELECT '" + query + "'"; plan.SQL != want {
			t.Fatalf("compile %q got SQL %q, want %q", query, plan.SQL, want)
		}
	}

	// Exactly one worker should still have its original PID (never restarted).
	preserved := 0
	for i, w := range pool.workers {
		w.mu.Lock()
		if w.cmd != nil && w.cmd.Process != nil && w.cmd.Process.Pid == initialPIDs[i] {
			preserved++
		}
		w.mu.Unlock()
	}
	if preserved != 1 {
		t.Fatalf("expected 1 healthy worker to keep its original PID while 1 restarted, got %d preserved", preserved)
	}
}

func newFramedTestCompiler(t *testing.T, replies []string, nextID int64) (*lqlStdioPool, *bytes.Buffer) {
	t.Helper()
	worker, written := newFramedTestWorker(t, replies, nextID)
	worker.cmd = &exec.Cmd{}
	worker.timeout = time.Second
	worker.protocol = 1
	worker.language = "0.1"
	idle := make(chan *lqlStdioWorker, 1)
	idle <- worker
	compiler := &lqlStdioPool{
		workers:  []*lqlStdioWorker{worker},
		idle:     idle,
		protocol: 1,
		language: "0.1",
		closeCh:  make(chan struct{}),
	}
	return compiler, written
}

func TestLQLStdioCompilerForwardsMaxComplexityPolicy(t *testing.T) {
	compiler, written := newFramedTestCompiler(t, []string{
		`{"id":1,"result":{"plan":{"sql":"SELECT 1","parameters":[],"output_schema":[]}}}`,
	}, 0)

	_, err := compiler.Compile(context.Background(), LQLCompileRequest{
		Source: "from events | limit 5",
		Target: "duckdb",
		Limit:  5,
	})
	if err != nil {
		t.Fatalf("Compile: %v", err)
	}

	var sent struct {
		Method string `json:"method"`
		Params struct {
			Policy struct {
				AllowedSources []string `json:"allowed_sources"`
				MaxResultRows  int      `json:"max_result_rows"`
				MaxComplexity  int      `json:"max_complexity"`
			} `json:"policy"`
		} `json:"params"`
	}
	if err := json.Unmarshal(written.Bytes(), &sent); err != nil {
		t.Fatalf("unmarshal compile request: %v", err)
	}
	if sent.Method != "compile" {
		t.Fatalf("method = %q, want %q", sent.Method, "compile")
	}
	if sent.Params.Policy.MaxComplexity != lqlDefaultMaxComplexity {
		t.Fatalf("policy.max_complexity = %d, want %d", sent.Params.Policy.MaxComplexity, lqlDefaultMaxComplexity)
	}
	if sent.Params.Policy.MaxResultRows != 5 {
		t.Fatalf("policy.max_result_rows = %d, want 5", sent.Params.Policy.MaxResultRows)
	}
}

func TestLQLStdioCompilerSurfacesPolicyDiagnosticAsCompileError(t *testing.T) {
	compiler, _ := newFramedTestCompiler(t, []string{
		`{"id":1,"error":{"code":"compile_failed","message":"LQL compilation failed","diagnostics":[{"code":"LQL103","severity":"error","message":"query complexity exceeds policy limit"}]}}`,
	}, 0)

	_, err := compiler.Compile(context.Background(), LQLCompileRequest{
		Source: "from events | limit 5",
		Target: "duckdb",
		Limit:  5,
	})
	var compileErr *LQLCompileError
	if !errors.As(err, &compileErr) {
		t.Fatalf("expected *LQLCompileError, got %T (%v)", err, err)
	}
	if compileErr.Unavailable {
		t.Fatalf("expected non-unavailable compile error so HTTP handler returns 400, got %#v", compileErr)
	}
	if len(compileErr.Diagnostics) != 1 || compileErr.Diagnostics[0].Code != "LQL103" {
		t.Fatalf("unexpected diagnostics: %#v", compileErr.Diagnostics)
	}
}

func newCompileRPCErrorTestCompiler(t *testing.T, reply string) *lqlStdioPool {
	t.Helper()
	compiler, _ := newFramedTestCompiler(t, []string{reply}, 0)
	return compiler
}

func TestLQLStdioCompilerCompileDiagnosticRPCError(t *testing.T) {
	reply := `{"id":1,"error":{"code":"compile_failed","message":"LQL compilation failed","diagnostics":[{"code":"LQL101","severity":"error","message":"unexpected token"}]}}`
	compiler := newCompileRPCErrorTestCompiler(t, reply)

	_, err := compiler.Compile(context.Background(), LQLCompileRequest{
		Source: "from events | bad",
		Target: "duckdb",
		Limit:  10,
	})
	var compileErr *LQLCompileError
	if !errors.As(err, &compileErr) {
		t.Fatalf("expected *LQLCompileError, got %T (%v)", err, err)
	}
	if compileErr.Unavailable {
		t.Fatalf("expected Unavailable=false for diagnostic RPC error, got true")
	}
	if len(compileErr.Diagnostics) != 1 || compileErr.Diagnostics[0].Code != "LQL101" || compileErr.Diagnostics[0].Message != "unexpected token" {
		t.Fatalf("unexpected diagnostics: %+v", compileErr.Diagnostics)
	}
}

func TestLQLStdioCompilerCompileClientRPCErrors(t *testing.T) {
	cases := []struct {
		code        string
		message     string
		wantMessage string
	}{
		{code: "invalid_params", message: "missing field", wantMessage: "missing field"},
		{code: "invalid_target", message: "unsupported target", wantMessage: "unsupported target"},
		{code: "invalid_policy", message: "policy rejected", wantMessage: "policy rejected"},
		{code: "invalid_schema", message: "unknown table", wantMessage: "unknown table"},
		{code: "invalid_request", message: "invalid json", wantMessage: "invalid json"},
		{code: "line_too_long", message: "request line exceeds limit", wantMessage: "request line exceeds limit"},
		{code: "compile_failed", message: "LQL compilation failed", wantMessage: "LQL compilation failed"},
		{code: "invalid_target", message: "", wantMessage: "invalid_target"},
	}

	for _, tc := range cases {
		name := tc.code
		if tc.message == "" {
			name += "_empty_message"
		}
		t.Run(name, func(t *testing.T) {
			replyBytes, err := json.Marshal(map[string]any{
				"id": 1,
				"error": map[string]any{
					"code":    tc.code,
					"message": tc.message,
				},
			})
			if err != nil {
				t.Fatal(err)
			}
			compiler := newCompileRPCErrorTestCompiler(t, string(replyBytes))

			_, err = compiler.Compile(context.Background(), LQLCompileRequest{
				Source: "from events | take 5",
				Target: "unsupported",
				Limit:  5,
			})
			var compileErr *LQLCompileError
			if !errors.As(err, &compileErr) {
				t.Fatalf("expected *LQLCompileError, got %T (%v)", err, err)
			}
			if compileErr.Unavailable {
				t.Fatalf("code %q: expected Unavailable=false, got true", tc.code)
			}
			if len(compileErr.Diagnostics) != 1 {
				t.Fatalf("code %q: expected 1 diagnostic, got %+v", tc.code, compileErr.Diagnostics)
			}
			diag := compileErr.Diagnostics[0]
			if diag.Code != tc.code || diag.Severity != "error" || diag.Message != tc.wantMessage {
				t.Fatalf("code %q: got diagnostic %+v, want code=%q severity=%q message=%q", tc.code, diag, tc.code, "error", tc.wantMessage)
			}
		})
	}
}

func TestLQLStdioCompilerCompileUnavailableRPCErrors(t *testing.T) {
	cases := []struct {
		code    string
		message string
	}{
		{code: "version_mismatch", message: "protocol or language version mismatch"},
		{code: "method_not_found", message: "unsupported protocol method"},
		{code: "unknown_internal_error", message: "unexpected compiler failure"},
		{code: "unknown_empty_message", message: ""},
	}

	for _, tc := range cases {
		t.Run(tc.code, func(t *testing.T) {
			replyBytes, err := json.Marshal(map[string]any{
				"id": 1,
				"error": map[string]any{
					"code":    tc.code,
					"message": tc.message,
				},
			})
			if err != nil {
				t.Fatal(err)
			}
			compiler := newCompileRPCErrorTestCompiler(t, string(replyBytes))

			_, err = compiler.Compile(context.Background(), LQLCompileRequest{
				Source: "from events | take 5",
				Target: "duckdb",
				Limit:  5,
			})
			var compileErr *LQLCompileError
			if !errors.As(err, &compileErr) {
				t.Fatalf("expected *LQLCompileError, got %T (%v)", err, err)
			}
			if !compileErr.Unavailable {
				t.Fatalf("code %q: expected Unavailable=true, got false", tc.code)
			}
			if compileErr.Error() == "" {
				t.Fatalf("code %q: expected non-empty error message", tc.code)
			}
		})
	}
}

func TestLQLStdioCompilerBindsClickHouseNamedParametersAndForwardsSchema(t *testing.T) {
	reply := `{"id":1,"result":{"plan":{"sql":"SELECT q.` + "`service`" + ` FROM (SELECT JSONExtractString(` + "`raw`" + `, 'service') AS ` + "`service`" + ` FROM ` + "`custom_events`" + `) AS q WHERE (q.` + "`service`" + ` = {p0:String}) LIMIT {p1:Int64}","parameters":[{"logical_type":"string","value":"api"},{"logical_type":"int","value":5}],"output_schema":[{"name":"service","field_type":"string","nullable":false}]}}}`
	worker, written := newFramedTestWorker(t, []string{reply}, 0)
	worker.cmd = &exec.Cmd{}
	worker.timeout = time.Second
	idle := make(chan *lqlStdioWorker, 1)
	idle <- worker
	compiler := &lqlStdioPool{
		workers: []*lqlStdioWorker{worker},
		idle:    idle,
		closeCh: make(chan struct{}),
	}

	schemaDoc, err := buildLQLSchemaDocument(lqlSchemaInput{
		Backend:   "clickhouse",
		Table:     "custom_events",
		RawColumn: "raw",
		StoreRaw:  true,
		Schema:    map[string]string{"svc": "service"},
	})
	if err != nil {
		t.Fatalf("buildLQLSchemaDocument: %v", err)
	}
	plan, err := compiler.Compile(context.Background(), LQLCompileRequest{
		Source: `from events | where service = "api" | take 5`,
		Target: "clickhouse",
		Limit:  5,
		Schema: schemaDoc,
	})
	if err != nil {
		t.Fatalf("Compile: %v", err)
	}
	if len(plan.Args) != 2 {
		t.Fatalf("len(Args) = %d, want 2: %#v", len(plan.Args), plan.Args)
	}
	wantArg0 := clickhouse.Named("p0", "api")
	wantArg1 := clickhouse.Named("p1", int64(5))
	if plan.Args[0] != wantArg0 {
		t.Fatalf("Args[0] = %#v, want %#v", plan.Args[0], wantArg0)
	}
	if plan.Args[1] != wantArg1 {
		t.Fatalf("Args[1] = %#v, want %#v", plan.Args[1], wantArg1)
	}
	if err := database.ValidateQuery(plan.SQL, plan.Args...); err != nil {
		t.Fatalf("ValidateQuery rejected compiled ClickHouse plan: %v\nSQL: %s", err, plan.SQL)
	}

	var sent struct {
		Method string `json:"method"`
		Params struct {
			Schema map[string]any `json:"schema"`
		} `json:"params"`
	}
	if err := json.Unmarshal(written.Bytes(), &sent); err != nil {
		t.Fatalf("unmarshal compile RPC request: %v", err)
	}
	if sent.Params.Schema == nil {
		t.Fatal("compile RPC request sent nil schema instead of connection-aware schema document")
	}
	if sent.Params.Schema["schema_version"] != "v1" {
		t.Fatalf("schema_version = %v, want v1", sent.Params.Schema["schema_version"])
	}
	sources, _ := sent.Params.Schema["sources"].(map[string]any)
	events, _ := sources["events"].(map[string]any)
	if events["physical"] != "custom_events" {
		t.Fatalf("sources.events.physical = %v, want custom_events", events["physical"])
	}
}

func TestBuildLQLSchemaDocumentDefaultsAndOverrides(t *testing.T) {
	for _, backend := range []string{"clickhouse", "postgres"} {
		doc, err := buildLQLSchemaDocument(lqlSchemaInput{
			Backend:  backend,
			StoreRaw: true,
		})
		if err != nil {
			t.Fatalf("buildLQLSchemaDocument(%s): %v", backend, err)
		}
		events := doc.Sources["events"]
		if events.Physical != "loza_events" {
			t.Fatalf("%s default physical table = %v, want loza_events", backend, events.Physical)
		}
		for _, field := range events.Fields {
			if field.Name == "timestamp" {
				if field.Physical.Column != "ts" || field.Physical.Storage != "projection" {
					t.Fatalf("%s timestamp mapping = %#v, want ts/projection", backend, field.Physical)
				}
			} else {
				if field.Physical.Column != "raw" || field.Physical.Storage != "raw" {
					t.Fatalf("%s field %v mapping = %#v, want raw/raw", backend, field.Name, field.Physical)
				}
			}
		}
	}

	custom, err := buildLQLSchemaDocument(lqlSchemaInput{
		Backend:   "clickhouse",
		Table:     "audit_events",
		RawColumn: "payload",
		StoreRaw:  true,
		Schema: map[string]string{
			"svc_col":     "service",
			"custom_attr": "custom.attr",
		},
		ColumnTypes: map[string]string{"custom.attr": "INT64"},
	})
	if err != nil {
		t.Fatalf("buildLQLSchemaDocument(custom): %v", err)
	}
	events := custom.Sources["events"]
	if events.Physical != "audit_events" {
		t.Fatalf("custom physical table = %v, want audit_events", events.Physical)
	}
	foundSvc, foundCustom := false, false
	for _, field := range events.Fields {
		switch field.Name {
		case "service":
			foundSvc = true
			if field.Physical.Column != "svc_col" || field.Physical.Storage != "projection" {
				t.Fatalf("custom service mapping = %#v, want svc_col/projection", field.Physical)
			}
		case "custom.attr":
			foundCustom = true
			if field.Physical.Column != "custom_attr" || field.Physical.Storage != "projection" || field.FieldType != "int" {
				t.Fatalf("custom.attr field = %#v", field)
			}
		case "error.code":
			if field.Physical.Column != "payload" || field.Physical.Storage != "raw" {
				t.Fatalf("unprojected field mapping = %#v, want payload/raw", field.Physical)
			}
		}
	}
	if !foundSvc || !foundCustom {
		t.Fatalf("missing expected projected fields: foundSvc=%v foundCustom=%v", foundSvc, foundCustom)
	}
}

func TestResolveLQLBinaryFallsBackToPATH(t *testing.T) {
	binDir := t.TempDir()
	binName := "lql-test-bin"
	if runtime.GOOS == "windows" {
		binName += ".exe"
	}
	binPath := filepath.Join(binDir, binName)
	if err := os.WriteFile(binPath, []byte("#!/bin/sh\nexit 0\n"), 0o755); err != nil {
		t.Fatalf("write fake lql binary: %v", err)
	}
	t.Setenv("PATH", binDir+string(os.PathListSeparator)+os.Getenv("PATH"))

	// Missing absolute path should fall back to PATH lookup by base name.
	missingAbs := filepath.Join(t.TempDir(), "nonexistent", binName)
	resolved, err := resolveLQLBinary(missingAbs)
	if err != nil {
		t.Fatalf("resolveLQLBinary(%q) failed: %v", missingAbs, err)
	}
	if resolved != binPath {
		t.Fatalf("resolved = %q, want %q", resolved, binPath)
	}
}

func TestResolveLQLBinaryReturnsActionableErrorWhenAbsent(t *testing.T) {
	t.Setenv("PATH", t.TempDir())
	missingPath := filepath.Join(t.TempDir(), "missing-lql-binary")

	_, err := resolveLQLBinary(missingPath)
	if err == nil {
		t.Fatal("expected error for missing LQL binary, got nil")
	}
	if !strings.Contains(err.Error(), missingPath) {
		t.Fatalf("expected error to name binary path %q, got: %v", missingPath, err)
	}
	if !strings.Contains(err.Error(), "lql.enabled: false") {
		t.Fatalf("expected error to mention lql.enabled: false, got: %v", err)
	}
}

func TestNoRemovedLQLAdapterStringRewriteHelpers(t *testing.T) {
	removed := map[string]bool{
		"normalizeDuckDBLQLPlan":     true,
		"isPostStageScopeDiagnostic": true,
		"injectInitialStageScope":    true,
	}
	entries, err := os.ReadDir(".")
	if err != nil {
		t.Fatal(err)
	}
	for _, entry := range entries {
		if entry.IsDir() || !strings.HasSuffix(entry.Name(), ".go") {
			continue
		}
		fset := token.NewFileSet()
		file, err := parser.ParseFile(fset, entry.Name(), nil, 0)
		if err != nil {
			t.Fatalf("parse %s: %v", entry.Name(), err)
		}
		for _, decl := range file.Decls {
			if fn, ok := decl.(*ast.FuncDecl); ok && removed[fn.Name.Name] {
				t.Fatalf("%s reintroduces removed adapter string-rewrite helper %s", entry.Name(), fn.Name.Name)
			}
		}
	}
}

func TestLQLStdioCompilerDuckDBContractEndToEnd(t *testing.T) {
	cfg := testLQLConfig(t, testLQLBinary(t))
	cfg.lqlMaxConcurrent = 1
	compiler, err := newLQLStdioCompiler(context.Background(), cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer compiler.Close(context.Background())

	schemaDoc := buildCollectorLQLSchema(cfg, false)
	if schemaDoc == nil {
		t.Fatal("buildCollectorLQLSchema returned nil")
	}

	db, err := sql.Open("duckdb", ":memory:")
	if err != nil {
		t.Fatalf("open duckdb: %v", err)
	}
	defer db.Close()
	if err := ensureSchema(db, cfg); err != nil {
		t.Fatalf("ensureSchema: %v", err)
	}

	now := time.Now().UTC().Truncate(time.Second)
	seedRows := []struct {
		eventID     string
		ts          time.Time
		collector   string
		environment string
		level       string
		statusCode  int
		durationMS  float64
		errorType   string
		errorStack  string
	}{
		{"evt-1", now.Add(-15 * time.Minute), "acme", "prod", "error", 502, 100.0, "PaymentGatewayTimeout", "stack-a"},
		{"evt-2", now.Add(-10 * time.Minute), "acme", "prod", "error", 502, 200.0, "PaymentGatewayTimeout", "stack-a"},
		{"evt-3", now.Add(-5 * time.Minute), "acme", "prod", "error", 500, 400.0, "DatabaseUnavailable", "stack-b"},
		{"evt-4", now.Add(-4 * time.Minute), "acme", "prod", "info", 200, 50.0, "", ""},
		{"evt-5", now.Add(-3 * time.Minute), "acme", "staging", "error", 503, 999.0, "StagingOnlyError", "stack-staging"},
		{"evt-6", now.Add(-2 * time.Minute), "other", "prod", "error", 504, 888.0, "OtherTenantError", "stack-other"},
	}
	for _, row := range seedRows {
		if _, err := db.Exec(
			`INSERT INTO events (event_id, timestamp, collector, environment, level, status_code, duration_ms, error_type, error_stack, raw)
			 VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
			row.eventID, row.ts, row.collector, row.environment, row.level, row.statusCode, row.durationMS, row.errorType, row.errorStack, "{}",
		); err != nil {
			t.Fatalf("insert seed row %s: %v", row.eventID, err)
		}
	}

	scope := LQLScope{Collector: "acme", Environment: "prod"}
	compileAndQuery := func(t *testing.T, query string) ([][]any, []string) {
		t.Helper()
		plan, err := compiler.Compile(context.Background(), LQLCompileRequest{
			Source: query,
			Target: "duckdb",
			Limit:  100,
			Schema: schemaDoc,
			Scope:  scope,
		})
		if err != nil {
			t.Fatalf("Compile(%q): %v", query, err)
		}
		rows, err := db.Query(plan.SQL, plan.Args...)
		if err != nil {
			t.Fatalf("DuckDB query failed for %q: %v\nSQL: %s\nArgs: %#v", query, err, plan.SQL, plan.Args)
		}
		defer rows.Close()
		cols, err := rows.Columns()
		if err != nil {
			t.Fatalf("rows.Columns: %v", err)
		}
		var result [][]any
		for rows.Next() {
			vals := make([]any, len(cols))
			ptrs := make([]any, len(cols))
			for i := range vals {
				ptrs[i] = &vals[i]
			}
			if err := rows.Scan(ptrs...); err != nil {
				t.Fatalf("rows.Scan: %v", err)
			}
			result = append(result, vals)
		}
		if err := rows.Err(); err != nil {
			t.Fatalf("rows.Err: %v", err)
		}
		return result, cols
	}

	t.Run("timeseries", func(t *testing.T) {
		rows, cols := compileAndQuery(t, `from events | where timestamp >= ago(1h) | timeseries 5m`)
		if len(rows) == 0 {
			t.Fatalf("expected non-empty timeseries rows, cols=%v", cols)
		}
	})

	t.Run("aliased bin and multi-column bin", func(t *testing.T) {
		rows, cols := compileAndQuery(t, `from events | where timestamp >= ago(1h) | summarize event_count = count() by bin(timestamp, 5m) | sort bin asc`)
		if len(rows) == 0 {
			t.Fatalf("expected non-empty bin rows, cols=%v", cols)
		}
		aliasedRows, aliasedCols := compileAndQuery(t, `from events | where timestamp >= ago(1h) | extend bucket = bin(timestamp, 5m) | summarize event_count = count() by bucket | sort bucket asc`)
		if len(aliasedRows) == 0 {
			t.Fatalf("expected non-empty aliased extend bin rows, cols=%v", aliasedCols)
		}
		projBinRows, projBinCols := compileAndQuery(t, `from events | project bucket = bin(timestamp, 5m) | sort bucket asc`)
		if len(projBinRows) != 4 {
			t.Fatalf("expected 4 scoped projected bin rows, got %d (cols=%v)", len(projBinRows), projBinCols)
		}
		multiRows, multiCols := compileAndQuery(t, `from events | summarize event_count = count() by status_code, bin(timestamp, 5m) | sort bin asc`)
		if len(multiRows) == 0 {
			t.Fatalf("expected non-empty multi-column bin rows, cols=%v", multiCols)
		}
	})

	t.Run("error.type and error.stack projections and outer subqueries", func(t *testing.T) {
		rows, cols := compileAndQuery(t, `from events | where level = "error" | summarize event_count = count() by error.type, error.stack | sort event_count desc`)
		if len(rows) != 2 {
			t.Fatalf("expected 2 scoped error groups (acme/prod only), got %d (cols=%v, rows=%v)", len(rows), cols, rows)
		}
		if rows[0][0] != "PaymentGatewayTimeout" || rows[0][1] != "stack-a" {
			t.Fatalf("unexpected top error group: %#v", rows[0])
		}
		projRows, _ := compileAndQuery(t, `from events | where level = "error" | project error.type, error.stack | sort error.type asc`)
		if len(projRows) != 3 {
			t.Fatalf("expected 3 scoped error rows, got %d (%#v)", len(projRows), projRows)
		}
	})

	t.Run("ago and now relative time windows", func(t *testing.T) {
		rows, _ := compileAndQuery(t, `from events | where timestamp >= ago(2h) and timestamp <= now() | sort timestamp desc`)
		if len(rows) != 4 {
			t.Fatalf("expected 4 scoped rows within [ago(2h), now()], got %d", len(rows))
		}
	})

	t.Run("single and batched percentiles", func(t *testing.T) {
		singleRows, _ := compileAndQuery(t, `from events | summarize latency_p95 = p95(duration_ms)`)
		if len(singleRows) != 1 {
			t.Fatalf("expected 1 row for single p95, got %d", len(singleRows))
		}
		batchedRows, cols := compileAndQuery(t, `from events | summarize latency_p50 = p50(duration_ms), latency_p95 = p95(duration_ms), latency_p99 = p99(duration_ms)`)
		if len(batchedRows) != 1 || len(cols) != 3 {
			t.Fatalf("expected 1 row x 3 cols for batched percentiles, got %d rows, cols=%v", len(batchedRows), cols)
		}
	})

	t.Run("scoped query with leading hash comments and extra whitespace compiles in one RPC call", func(t *testing.T) {
		worker := compiler.workers[0]
		worker.mu.Lock()
		beforeID := worker.nextID
		worker.mu.Unlock()

		query := "# Count scoped errors by error.type\n  # with extra whitespace after from\nfrom    events\n| where level = \"error\"\n| summarize event_count = count() by error.type\n| sort event_count desc"
		plan, err := compiler.Compile(context.Background(), LQLCompileRequest{
			Source: query,
			Target: "duckdb",
			Limit:  100,
			Schema: schemaDoc,
			Scope:  scope,
		})
		if err != nil {
			t.Fatalf("Compile commented scoped query: %v", err)
		}

		worker.mu.Lock()
		afterID := worker.nextID
		worker.mu.Unlock()
		if gotRPCs := afterID - beforeID; gotRPCs != 1 {
			t.Fatalf("expected scoped commented query to compile in 1 RPC call, made %d", gotRPCs)
		}

		rows, err := db.Query(plan.SQL, plan.Args...)
		if err != nil {
			t.Fatalf("DuckDB query failed: %v\nSQL: %s\nArgs: %#v", err, plan.SQL, plan.Args)
		}
		defer rows.Close()
		var gotTypes []string
		for rows.Next() {
			var errType string
			var cnt int64
			if err := rows.Scan(&errType, &cnt); err != nil {
				t.Fatalf("scan: %v", err)
			}
			gotTypes = append(gotTypes, errType)
		}
		if err := rows.Err(); err != nil {
			t.Fatalf("rows.Err: %v", err)
		}
		if len(gotTypes) != 2 || gotTypes[0] != "PaymentGatewayTimeout" || gotTypes[1] != "DatabaseUnavailable" {
			t.Fatalf("expected isolated acme/prod error types [PaymentGatewayTimeout DatabaseUnavailable], got %v", gotTypes)
		}
	})
}

func TestLQLStdioCompilerDoesNotRetryLQL102ScopeDiagnostics(t *testing.T) {
	for _, field := range []string{"collector", "environment"} {
		t.Run(field, func(t *testing.T) {
			diagMsg := fmt.Sprintf("unknown field '%s'", field)
			reply := fmt.Sprintf(
				`{"id":1,"error":{"code":"compile_failed","message":"LQL compilation failed","diagnostics":[{"code":"LQL102","severity":"error","message":%q}]}}`,
				diagMsg,
			)
			compiler, written := newFramedTestCompiler(t, []string{reply}, 0)

			source := fmt.Sprintf(`from events | summarize count() by level | where %s = "acme"`, field)
			_, err := compiler.Compile(context.Background(), LQLCompileRequest{
				Source: source,
				Target: "duckdb",
				Limit:  10,
				Scope:  LQLScope{Collector: "acme", Environment: "prod"},
			})
			var compileErr *LQLCompileError
			if !errors.As(err, &compileErr) {
				t.Fatalf("expected *LQLCompileError, got %T (%v)", err, err)
			}
			if compileErr.Unavailable {
				t.Fatalf("expected Unavailable=false, got true")
			}
			if len(compileErr.Diagnostics) != 1 || compileErr.Diagnostics[0].Code != "LQL102" || compileErr.Diagnostics[0].Message != diagMsg {
				t.Fatalf("unexpected diagnostics: %+v", compileErr.Diagnostics)
			}

			lines := strings.Split(strings.TrimSpace(written.String()), "\n")
			if len(lines) != 1 {
				t.Fatalf("expected exactly 1 compile RPC call without retry, got %d requests:\n%s", len(lines), written.String())
			}
			var sent struct {
				Method string `json:"method"`
				Params struct {
					Query string   `json:"query"`
					Scope LQLScope `json:"scope"`
				} `json:"params"`
			}
			if err := json.Unmarshal([]byte(lines[0]), &sent); err != nil {
				t.Fatalf("unmarshal sent RPC: %v", err)
			}
			if sent.Method != "compile" {
				t.Fatalf("method = %q, want compile", sent.Method)
			}
			if sent.Params.Query != source {
				t.Fatalf("query was mutated: got %q, want %q", sent.Params.Query, source)
			}
			if sent.Params.Scope.Collector != "acme" || sent.Params.Scope.Environment != "prod" {
				t.Fatalf("scope was stripped or altered: got %+v", sent.Params.Scope)
			}
		})
	}
}

func BenchmarkLQLStdioCompilerParallel(b *testing.B) {
	for _, maxConcurrent := range []int{1, 4} {
		b.Run(fmt.Sprintf("workers=%d", maxConcurrent), func(b *testing.B) {
			compiler := newMockLQLStdioCompilerWithConcurrency(b, maxConcurrent)
			req := LQLCompileRequest{
				Source: "__delay__:5",
				Target: "duckdb",
				Limit:  10,
			}
			b.ResetTimer()
			b.RunParallel(func(pb *testing.PB) {
				for pb.Next() {
					if _, err := compiler.Compile(context.Background(), req); err != nil {
						b.Fatalf("Compile: %v", err)
					}
				}
			})
			b.StopTimer()
		})
	}
}

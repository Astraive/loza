package main

import (
	"bufio"
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"go/ast"
	"go/parser"
	"go/token"
	"io"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"testing"
	"time"

	_ "github.com/marcboeker/go-duckdb"
)

func testLQLBinary(t *testing.T) string {
	t.Helper()
	if binary := os.Getenv("LOZA_LQL_BINARY"); binary != "" {
		return binary
	}
	candidates := []string{
		filepath.Join("..", "..", "..", "..", "lql", "target", "debug", "lql.exe"),
		filepath.Join("..", "..", "..", "lql", "target", "debug", "lql.exe"),
	}
	for _, candidate := range candidates {
		if _, err := os.Stat(candidate); err == nil {
			return candidate
		}
	}
	t.Skip("LQL binary unavailable")
	return ""
}

func shippedCollectorDefaults(t *testing.T) fileConfig {
	t.Helper()
	path, err := filepath.Abs(filepath.Join("..", "..", "loza-collector.defaults.yaml"))
	if err != nil {
		t.Fatalf("resolve shipped collector defaults: %v", err)
	}
	t.Setenv("LOZA_COLLECTOR_DEFAULTS", path)
	defaults, err := defaultFileConfig()
	if err != nil {
		t.Fatalf("load shipped collector defaults: %v", err)
	}
	return defaults
}

func testLQLConfig(t *testing.T, binary string) collectorConfig {
	t.Helper()
	defaults := shippedCollectorDefaults(t)
	t.Setenv(lqlMockCompilerVersionEnv, defaults.LQL.ExpectedCompilerVersion)
	return collectorConfig{
		lqlBinary:           binary,
		lqlExpectedProtocol: defaults.LQL.ExpectedProtocolVersion,
		lqlExpectedCompiler: defaults.LQL.ExpectedCompilerVersion,
		lqlExpectedLanguage: defaults.LQL.ExpectedLanguageVersion,
		lqlStartupTimeout:   defaults.LQL.StartupTimeout,
		lqlCompileTimeout:   defaults.LQL.CompileTimeout,
		lqlMaxConcurrent:    defaults.LQL.MaxConcurrentRequests,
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
	plan, err := compiler.Compile(context.Background(), LQLCompileRequest{
		Source: "from events | where level = \"error\"", Target: "duckdb", Limit: 10,
		Scope: LQLScope{Collector: "acme", Environment: "prod"},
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
	if _, err := db.Exec(`CREATE TABLE events (level VARCHAR, collector VARCHAR, environment VARCHAR);
		INSERT INTO events VALUES ('error', 'acme', 'prod'), ('info', 'acme', 'prod'), ('error', 'other', 'prod')`); err != nil {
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
	compiler, err := newLQLStdioCompiler(context.Background(), testLQLConfig(t, testLQLBinary(t)))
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
	if worker.cmd == nil || worker.cmd.Process == nil || worker.cmd.Process.Pid == previousPID {
		t.Fatalf("compiler process was not replaced: old pid=%d", previousPID)
	}
}

func TestLQLStdioCompilerBacksOffFailedRestarts(t *testing.T) {
	binary := testLQLBinary(t)
	compiler, err := newLQLStdioCompiler(context.Background(), testLQLConfig(t, binary))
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
	compiler := &lqlStdioWorker{
		stdin:    responseWriteCloser{writer: writer, response: "{\"id\":999,\"result\":{\"stale\":true}}\n"},
		stdout:   bufio.NewReader(reader),
		protocol: 1,
		language: "0.1",
	}
	compiler.mu.Lock()
	compiler.startReaderLocked()
	compiler.mu.Unlock()
	defer func() {
		_ = writer.Close()
		<-compiler.readerDone
	}()
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if _, err := compiler.requestLocked(ctx, "compile", map[string]any{}); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("expected mismatched response to be ignored until the request deadline, got %v", err)
	}
}

// TestRequestLockedBindsReaderBeforeTimeout reproduces the reported race: a
// request that times out must leave its reader goroutine attached to the
// process it started with, so a restart's new stdout is never consumed by the
// abandoned goroutine. Running on one P keeps the goroutine from being
// scheduled until after the simulated restart swaps c.stdout.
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
		compiler := &lqlStdioWorker{
			stdin:    discardWriteCloser{},
			stdout:   bufio.NewReader(oldSource),
			protocol: 1,
			language: "0.1",
		}
		compiler.mu.Lock()
		compiler.startReaderLocked()
		compiler.mu.Unlock()
		ctx, cancel := context.WithCancel(context.Background())
		cancel() // make the request return through ctx.Done() immediately

		if _, err := compiler.requestLocked(ctx, "compile", nil); !errors.Is(err, context.Canceled) {
			close(oldSource.gate)
			t.Fatalf("attempt %d: expected cancellation, got %v", attempt, err)
		}

		// Simulate killLocked/startLocked installing a new process's stdout.
		compiler.stdout = bufio.NewReader(newSource)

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

func newFramedTestCompiler(t *testing.T, replies []string, nextID int64) (*lqlStdioWorker, *bytes.Buffer) {
	t.Helper()
	written := &bytes.Buffer{}
	framed := ""
	if len(replies) > 0 {
		framed = strings.Join(replies, "\n") + "\n"
	}
	reader, writer := io.Pipe()
	compiler := &lqlStdioWorker{
		stdin:  lqlRecordingWriter{buf: written, response: responseWriteCloser{writer: writer, response: framed}},
		stdout: bufio.NewReader(reader),
		nextID: nextID,
	}
	compiler.startReaderLocked()
	t.Cleanup(func() {
		_ = compiler.stdin.Close()
		<-compiler.readerDone
	})
	return compiler, written
}

// A stale reply (from a previous request or older process) that arrives before
// the matching reply must not be returned as the current response.
func TestLQLRequestLockedCorrelatesReplyByID(t *testing.T) {
	compiler, written := newFramedTestCompiler(t, []string{
		`{"id":1,"result":{"marker":"stale-from-old-process"}}`,
		`{"id":41,"result":{"marker":"stale-previous-request"}}`,
		`{"id":42,"result":{"marker":"correct"}}`,
	}, 41)

	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	response, err := compiler.requestLocked(ctx, "compile", map[string]any{"query": "from events"})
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
	compiler, _ := newFramedTestCompiler(t, []string{
		`{"id":7,"result":{"marker":"stale"}}`,
	}, 41)

	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	_, err := compiler.requestLocked(ctx, "compile", map[string]any{})
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("expected mismatched-id reply to be ignored until the request deadline, got %v", err)
	}
}

const lqlMockServerEnv = "LOZA_LQL_MOCK_STDIO"
const lqlMockCompilerVersionEnv = "LOZA_LQL_MOCK_COMPILER_VERSION"

// init turns the test binary into a minimal LQL stdio subprocess when it is
// re-executed with lqlMockServerEnv set. It speaks just enough of the protocol
// for the adapter: a handshake, an immediately answered "compile" request, and
// a deliberately slow "slow" request used to exercise cancellation.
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
				Policy     struct {
					MaxResultRows int `json:"max_result_rows"`
				} `json:"policy"`
				Scope LQLScope `json:"scope"`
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
		var envelope map[string]any
		switch req.Method {
		case "handshake":
			envelope = map[string]any{
				"id": req.ID,
				"result": map[string]any{
					"compiler_version": os.Getenv(lqlMockCompilerVersionEnv),
					"language_version": "0.1",
					"protocol_version": 1,
				},
			}
		case "slow":
			time.Sleep(300 * time.Millisecond)
			envelope = map[string]any{
				"id":     req.ID,
				"result": map[string]any{"plan": lqlMockPlan("slow")},
			}
		default:
			compileCount++
			if strings.HasPrefix(req.Params.Query, "slow:") {
				time.Sleep(200 * time.Millisecond)
			}
			if strings.HasPrefix(req.Params.Query, "error:") {
				envelope = map[string]any{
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
				}
				break
			}
			plan := lqlMockPlan(req.Params.Query)
			plan["parameters"] = []map[string]any{
				{"logical_type": "string", "value": req.Params.Scope.Collector},
				{"logical_type": "string", "value": req.Params.Scope.Environment},
				{"logical_type": "string", "value": req.Params.Target},
				{"logical_type": "int", "value": float64(req.Params.Policy.MaxResultRows)},
				{"logical_type": "int", "value": float64(compileCount)},
			}
			plan["output_schema"] = []map[string]any{
				{"name": "message", "field_type": "string", "nullable": false},
			}
			envelope = map[string]any{
				"id":     req.ID,
				"result": map[string]any{"plan": plan},
			}
		}
		line, _ := json.Marshal(envelope)
		_, _ = writer.Write(line)
		_ = writer.WriteByte('\n')
		_ = writer.Flush()
	}
}

func lqlMockPlan(query string) map[string]any {
	return map[string]any{
		"sql":           "SELECT '" + query + "'",
		"parameters":    []any{},
		"output_schema": []any{},
	}
}

// TestLQLStdioCompilerCancelThenTwoRequests verifies that cancelling one
// request cannot desync the stdio protocol: the persistent reader drains the
// stale response, and two subsequent requests each get their own response.
func TestLQLStdioCompilerCancelThenTwoRequests(t *testing.T) {
	t.Setenv(lqlMockServerEnv, "1")
	binary, err := filepath.Abs(os.Args[0])
	if err != nil {
		t.Fatal(err)
	}
	compiler, err := newLQLStdioCompiler(context.Background(), testLQLConfig(t, binary))
	if err != nil {
		t.Fatal(err)
	}
	defer compiler.Close(context.Background())

	worker := compiler.workers[0]
	// A single reader owns stdout for the lifetime of the subprocess.
	if got := worker.activeReaders.Load(); got != 1 {
		t.Fatalf("expected one stdout reader after handshake, got %d", got)
	}

	// Cancel a request while the mock subprocess is still producing it.
	worker.mu.Lock()
	slowCtx, cancelSlow := context.WithTimeout(context.Background(), 50*time.Millisecond)
	_, err = worker.requestLocked(slowCtx, "slow", map[string]any{"query": "cancelled"})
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
	pool, err := newLQLStdioCompiler(context.Background(), testLQLConfig(t, binary))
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
	t.Setenv(lqlMockServerEnv, "1")
	binary, err := filepath.Abs(os.Args[0])
	if err != nil {
		t.Fatal(err)
	}
	pool, err := newLQLStdioCompiler(context.Background(), testLQLConfig(t, binary))
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Close(context.Background())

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
	}

	seenCounts := make(map[float64]bool)
	for i, req := range variants {
		plan, err := pool.Compile(context.Background(), req)
		if err != nil {
			t.Fatalf("variant %d failed: %v", i, err)
		}
		// Mock server places its monotonic compileCount in Args[4].
		count, ok := plan.Args[4].(float64)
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
	t.Setenv(lqlMockServerEnv, "1")
	binary, err := filepath.Abs(os.Args[0])
	if err != nil {
		t.Fatal(err)
	}
	pool, err := newLQLStdioCompiler(context.Background(), testLQLConfig(t, binary))
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Close(context.Background())

	worker := pool.workers[0]
	worker.mu.Lock()
	initialPID := worker.cmd.Process.Pid
	worker.mu.Unlock()

	// Timeout a slow compilation via context deadline.
	timeoutCtx, cancel := context.WithTimeout(context.Background(), 40*time.Millisecond)
	_, err = pool.Compile(timeoutCtx, LQLCompileRequest{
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

	// Subsequent requests must succeed (using healthy worker and restarting the failed one).
	for _, query := range []string{"healthy-1", "healthy-2", "healthy-3"} {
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

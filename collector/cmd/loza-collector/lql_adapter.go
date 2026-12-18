package main

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/ClickHouse/clickhouse-go/v2"
	lru "github.com/hashicorp/golang-lru/v2"
)

const (
	maxLQLConcurrentRequests = 64
	defaultLQLPlanCacheSize  = 1024
	maxLQLUndrainedResponses = 32
	lqlMaxStderrBytes        = 8 * 1024
	lqlMaxStdoutLineBytes    = 8 * 1024 * 1024
	lqlDefaultMaxComplexity  = 64
	lqlDefaultMaxParameters  = 64
)

var errLQLLineTooLong = errors.New("lql stdout line exceeds maximum size")

type boundedBuffer struct {
	mu        sync.Mutex
	buf       []byte
	limit     int
	truncated bool
}

func newBoundedBuffer(limit int) *boundedBuffer {
	return &boundedBuffer{limit: limit}
}

func (b *boundedBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.limit <= 0 {
		if len(p) > 0 {
			b.truncated = true
		}
		return len(p), nil
	}
	remaining := b.limit - len(b.buf)
	if remaining > 0 {
		if len(p) <= remaining {
			b.buf = append(b.buf, p...)
		} else {
			b.buf = append(b.buf, p[:remaining]...)
			b.truncated = true
		}
	} else if len(p) > 0 {
		b.truncated = true
	}
	return len(p), nil
}

func (b *boundedBuffer) String() string {
	if b == nil {
		return ""
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	out := strings.TrimSpace(string(b.buf))
	if out == "" {
		return ""
	}
	if b.truncated {
		return out + " (truncated)"
	}
	return out
}

func wrapLQLStderr(err error, stderr *boundedBuffer) error {
	if err == nil || stderr == nil {
		return err
	}
	if msg := stderr.String(); msg != "" {
		return fmt.Errorf("%w (stderr: %s)", err, msg)
	}
	return err
}

func isLQLClientRPCErrorCode(code string) bool {
	switch code {
	case "invalid_params",
		"invalid_target",
		"invalid_policy",
		"invalid_schema",
		"invalid_request",
		"line_too_long",
		"compile_failed":
		return true
	default:
		return false
	}
}

func readLineBounded(reader *bufio.Reader, maxBytes int) ([]byte, error) {
	var line []byte
	for {
		fragment, err := reader.ReadSlice('\n')
		if err == nil {
			payload := fragment
			if len(payload) > 0 && payload[len(payload)-1] == '\n' {
				payload = payload[:len(payload)-1]
			}
			if len(line)+len(payload) > maxBytes {
				return nil, errLQLLineTooLong
			}
			if len(line) == 0 {
				out := make([]byte, len(payload))
				copy(out, payload)
				return out, nil
			}
			return append(line, payload...), nil
		}
		if errors.Is(err, bufio.ErrBufferFull) {
			if len(line)+len(fragment) > maxBytes {
				return nil, errLQLLineTooLong
			}
			line = append(line, fragment...)
			continue
		}
		return nil, err
	}
}

type lqlStdioPool struct {
	workers   []*lqlStdioWorker
	idle      chan *lqlStdioWorker
	cache     *lru.Cache[string, ParameterizedPlan]
	protocol  int
	compiler  string
	language  string
	closeOnce sync.Once
	closeCh   chan struct{}
	closed    atomic.Bool
}

type lqlPlanCacheKey struct {
	ProtocolVersion int                 `json:"pv"`
	CompilerVersion string              `json:"c"`
	LanguageVersion string              `json:"l"`
	Target          string              `json:"t"`
	Limit           int                 `json:"n"`
	Collector       string              `json:"co"`
	Environment     string              `json:"e"`
	Source          string              `json:"s"`
	Schema          json.RawMessage     `json:"sc,omitempty"`
	Parameters      []lqlCanonicalParam `json:"p,omitempty"`
}

type lqlCanonicalParam struct {
	Name  string          `json:"n"`
	Type  string          `json:"t"`
	Value json.RawMessage `json:"v"`
}

type lqlStdioWorker struct {
	mu                 sync.Mutex
	cmd                *exec.Cmd
	stdin              io.WriteCloser
	stdout             *bufio.Reader
	stderr             *boundedBuffer
	binary             string
	protocol           int
	compiler           string
	language           string
	timeout            time.Duration
	startupTimeout     time.Duration
	schema             *LQLSchemaDocument
	nextID             int64
	restartFailures    uint
	restartNotBefore   time.Time
	lastRestartError   error
	maxStdoutLineBytes int

	// procMu mirrors the currently running subprocess handle and stdin pipe so
	// Close can terminate an active subprocess without blocking on mu while
	// requestLocked is waiting on stdout.
	procMu      sync.Mutex
	activeCmd   *exec.Cmd
	activeStdin io.WriteCloser
	closed      atomic.Bool

	// A single reader goroutine owns the stdout pipe for the lifetime of the
	// subprocess. It dispatches each response to the request waiting on it, so
	// a cancelled request can never leave unread bytes that desync the stream.
	pendingMu sync.Mutex
	pending   map[int64]chan lqlRPCResult
	// outstanding records request IDs in issue order, including cancelled
	// ones, so a protocol variant that omits the response id can still match
	// responses in order and discard the reply to a cancelled request.
	outstanding   []int64
	readerDone    chan struct{}
	readerErr     error
	activeReaders atomic.Int64
}

func resolveLQLBinary(binary string) (string, error) {
	trimmed := strings.TrimSpace(binary)
	if trimmed == "" {
		return "", errors.New("lql compiler binary is empty; set lql.binary or set lql.enabled: false for local development")
	}
	if info, err := os.Stat(trimmed); err == nil && !info.IsDir() {
		return trimmed, nil
	}
	if resolved, err := exec.LookPath(trimmed); err == nil {
		return resolved, nil
	}
	if filepath.IsAbs(trimmed) {
		if resolved, err := exec.LookPath(filepath.Base(trimmed)); err == nil {
			return resolved, nil
		}
	}
	return "", fmt.Errorf("lql compiler binary %q not found (and %q not found in PATH); install the lql binary, set lql.binary to its path, or set lql.enabled: false for local development", trimmed, filepath.Base(trimmed))
}

func newLQLStdioCompiler(ctx context.Context, cfg collectorConfig) (*lqlStdioPool, error) {
	if strings.TrimSpace(cfg.lqlBinary) == "" {
		return nil, errors.New("lql compiler binary is empty; set lql.binary or set lql.enabled: false for local development")
	}
	maxConcurrent := cfg.lqlMaxConcurrent
	if maxConcurrent < 0 {
		return nil, errors.New("lql.max_concurrent_requests must be >= 1")
	}
	if maxConcurrent == 0 {
		maxConcurrent = 1
	}
	if maxConcurrent > maxLQLConcurrentRequests {
		return nil, fmt.Errorf("lql.max_concurrent_requests must be <= %d", maxLQLConcurrentRequests)
	}
	resolvedBinary, err := resolveLQLBinary(cfg.lqlBinary)
	if err != nil {
		return nil, err
	}
	startup := cfg.lqlStartupTimeout
	if startup <= 0 {
		startup = 5 * time.Second
	}
	compileTimeout := cfg.lqlCompileTimeout
	if compileTimeout <= 0 {
		compileTimeout = 5 * time.Second
	}
	protocol := cfg.lqlExpectedProtocol
	if protocol == 0 {
		protocol = 1
	}
	language := cfg.lqlExpectedLanguage
	if language == "" {
		language = "0.1"
	}
	schema := buildCollectorLQLSchema(cfg, true)
	planCache, err := lru.New[string, ParameterizedPlan](defaultLQLPlanCacheSize)
	if err != nil {
		return nil, fmt.Errorf("initialize lql plan cache: %w", err)
	}

	workers := make([]*lqlStdioWorker, maxConcurrent)
	startErrs := make([]error, maxConcurrent)
	startCtx, cancel := context.WithTimeout(ctx, startup)
	defer cancel()

	var wg sync.WaitGroup
	for i := 0; i < maxConcurrent; i++ {
		worker := &lqlStdioWorker{
			binary:         resolvedBinary,
			protocol:       protocol,
			compiler:       cfg.lqlExpectedCompiler,
			language:       language,
			timeout:        compileTimeout,
			startupTimeout: startup,
			schema:         schema,
		}
		workers[i] = worker
		wg.Add(1)
		go func(idx int, w *lqlStdioWorker) {
			defer wg.Done()
			startErrs[idx] = w.start(startCtx)
		}(i, worker)
	}
	wg.Wait()

	var firstErr error
	for _, err := range startErrs {
		if err != nil && firstErr == nil {
			firstErr = err
		}
	}
	if firstErr != nil {
		for _, w := range workers {
			if w != nil {
				_ = w.close()
			}
		}
		return nil, firstErr
	}

	idle := make(chan *lqlStdioWorker, maxConcurrent)
	for _, w := range workers {
		idle <- w
	}
	return &lqlStdioPool{
		workers:  workers,
		idle:     idle,
		cache:    planCache,
		protocol: protocol,
		compiler: cfg.lqlExpectedCompiler,
		language: language,
		closeCh:  make(chan struct{}),
	}, nil
}

func (p *lqlStdioPool) Compile(ctx context.Context, req LQLCompileRequest) (ParameterizedPlan, error) {
	if p.closed.Load() {
		return ParameterizedPlan{}, NewLQLCompilerUnavailable(errors.New("lql compiler closed"))
	}
	if req.Limit <= 0 {
		req.Limit = defaultLQLPageSize
	}
	if req.Limit > maxLQLPaginationWindow {
		req.Limit = maxLQLPaginationWindow
	}
	source := strings.TrimSpace(req.Source)
	if source == "" {
		return ParameterizedPlan{}, NewLQLCompileError(LQLDiagnostic{Code: "LQL000", Severity: "error", Message: "query is empty"})
	}
	cacheKey, cacheable := p.planCacheKey(source, req)
	if cacheable && p.cache != nil {
		if cached, ok := p.cache.Get(cacheKey); ok {
			return cloneParameterizedPlan(cached), nil
		}
	}

	var worker *lqlStdioWorker
	select {
	case <-p.closeCh:
		return ParameterizedPlan{}, NewLQLCompilerUnavailable(errors.New("lql compiler closed"))
	case <-ctx.Done():
		return ParameterizedPlan{}, ctx.Err()
	case worker = <-p.idle:
	}
	defer func() {
		p.idle <- worker
	}()
	if p.closed.Load() {
		return ParameterizedPlan{}, NewLQLCompilerUnavailable(errors.New("lql compiler closed"))
	}

	plan, err := worker.compile(ctx, source, req)
	if err != nil {
		return ParameterizedPlan{}, err
	}
	if cacheable && p.cache != nil {
		p.cache.Add(cacheKey, cloneParameterizedPlan(plan))
	}
	return plan, nil
}

func (p *lqlStdioPool) Close(context.Context) error {
	p.closed.Store(true)
	p.closeOnce.Do(func() {
		if p.closeCh != nil {
			close(p.closeCh)
		}
	})
	var errs []error
	for _, worker := range p.workers {
		if worker == nil {
			continue
		}
		if err := worker.close(); err != nil {
			errs = append(errs, err)
		}
	}
	return errors.Join(errs...)
}

func (p *lqlStdioPool) planCacheKey(source string, req LQLCompileRequest) (string, bool) {
	key := lqlPlanCacheKey{
		ProtocolVersion: p.protocol,
		CompilerVersion: p.compiler,
		LanguageVersion: p.language,
		Target:          req.Target,
		Limit:           req.Limit,
		Collector:       req.Scope.Collector,
		Environment:     req.Scope.Environment,
		Source:          source,
	}
	if req.Schema != nil {
		encodedSchema, err := json.Marshal(req.Schema)
		if err != nil {
			return "", false
		}
		key.Schema = json.RawMessage(encodedSchema)
	}
	if len(req.Parameters) > 0 {
		names := make([]string, 0, len(req.Parameters))
		for name := range req.Parameters {
			names = append(names, name)
		}
		slices.Sort(names)
		params := make([]lqlCanonicalParam, 0, len(names))
		for _, name := range names {
			param := req.Parameters[name]
			encodedValue, err := json.Marshal(param.Value)
			if err != nil {
				return "", false
			}
			params = append(params, lqlCanonicalParam{
				Name:  name,
				Type:  param.Type,
				Value: json.RawMessage(encodedValue),
			})
		}
		key.Parameters = params
	}
	encoded, err := json.Marshal(key)
	if err != nil {
		return "", false
	}
	return string(encoded), true
}

func cloneParameterizedPlan(plan ParameterizedPlan) ParameterizedPlan {
	cloned := plan
	if plan.Args != nil {
		cloned.Args = make([]any, len(plan.Args))
		for i, arg := range plan.Args {
			cloned.Args[i] = clonePlanValue(arg)
		}
	}
	if plan.OutputSchema != nil {
		cloned.OutputSchema = make([]LQLColumn, len(plan.OutputSchema))
		copy(cloned.OutputSchema, plan.OutputSchema)
	}
	return cloned
}

func clonePlanValue(v any) any {
	switch typed := v.(type) {
	case []any:
		cp := make([]any, len(typed))
		for i, elem := range typed {
			cp[i] = clonePlanValue(elem)
		}
		return cp
	case map[string]any:
		cp := make(map[string]any, len(typed))
		for k, elem := range typed {
			cp[k] = clonePlanValue(elem)
		}
		return cp
	default:
		return v
	}
}

func (w *lqlStdioWorker) start(ctx context.Context) error {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.startLocked(ctx)
}

func (w *lqlStdioWorker) startLocked(ctx context.Context) error {
	cmd := exec.Command(w.binary, "serve", "--stdio")
	stderr := newBoundedBuffer(lqlMaxStderrBytes)
	cmd.Stderr = stderr
	stdin, err := cmd.StdinPipe()
	if err != nil {
		return err
	}
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		_ = stdin.Close()
		return err
	}
	if err := cmd.Start(); err != nil {
		_ = stdin.Close()
		return wrapLQLStderr(err, stderr)
	}
	w.cmd, w.stdin, w.stdout, w.stderr = cmd, stdin, bufio.NewReader(stdout), stderr
	w.procMu.Lock()
	w.activeCmd = cmd
	w.activeStdin = stdin
	w.procMu.Unlock()
	w.startReaderLocked()
	response, err := w.requestLocked(ctx, "handshake", map[string]any{})
	if err != nil {
		_ = w.killLocked()
		return fmt.Errorf("lql handshake failed: %w", wrapLQLStderr(err, stderr))
	}
	var result struct {
		CompilerVersion string `json:"compiler_version"`
		LanguageVersion string `json:"language_version"`
		ProtocolVersion int    `json:"protocol_version"`
	}
	if err := json.Unmarshal(response.Result, &result); err != nil {
		_ = w.killLocked()
		return fmt.Errorf("invalid lql handshake: %w", wrapLQLStderr(err, stderr))
	}
	if result.ProtocolVersion != w.protocol || (w.compiler != "" && result.CompilerVersion != w.compiler) || result.LanguageVersion != w.language {
		_ = w.killLocked()
		return wrapLQLStderr(fmt.Errorf("lql version mismatch: protocol=%d compiler=%s language=%s", result.ProtocolVersion, result.CompilerVersion, result.LanguageVersion), stderr)
	}
	return nil
}

func (w *lqlStdioWorker) compile(ctx context.Context, source string, req LQLCompileRequest) (ParameterizedPlan, error) {
	deadline := w.timeout
	if deadline <= 0 {
		deadline = 5 * time.Second
	}
	compileCtx, cancel := context.WithTimeout(ctx, deadline)
	defer cancel()
	w.mu.Lock()
	defer w.mu.Unlock()
	if err := w.ensureStartedLocked(compileCtx); err != nil {
		return ParameterizedPlan{}, NewLQLCompilerUnavailable(err)
	}
	var schema any
	target := strings.ToLower(strings.TrimSpace(req.Target))
	if req.Schema != nil {
		schema = req.Schema
	} else if (target == "" || target == "duckdb") && w.schema != nil {
		schema = w.schema
	}
	response, err := w.requestLocked(compileCtx, "compile", map[string]any{
		"query":      source,
		"target":     req.Target,
		"parameters": req.Parameters,
		"schema":     schema,
		"policy": map[string]any{
			"allowed_sources": []string{"events"},
			"max_result_rows": req.Limit,
			"max_complexity":  lqlDefaultMaxComplexity,
			"max_parameters":  lqlDefaultMaxParameters,
		},
		"scope": req.Scope,
	})
	if err != nil {
		if (errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded)) &&
			!w.isReaderDoneLocked() &&
			w.undrainedCount() <= maxLQLUndrainedResponses {
			return ParameterizedPlan{}, NewLQLCompilerUnavailable(err)
		}
		stderr := w.stderr
		_ = w.killLocked()
		err = wrapLQLStderr(err, stderr)
		w.recordFailureLocked(err)
		return ParameterizedPlan{}, NewLQLCompilerUnavailable(err)
	}
	if response.Error != nil {
		if len(response.Error.Diagnostics) > 0 {
			if isPostStageScopeDiagnostic(response.Error.Diagnostics) && strings.TrimSpace(req.Scope.Collector) != "" {
				if scopedSource, scopedParams, ok := injectInitialStageScope(source, req.Parameters, req.Scope); ok {
					retryResp, retryErr := w.requestLocked(compileCtx, "compile", map[string]any{
						"query":      scopedSource,
						"target":     req.Target,
						"parameters": scopedParams,
						"schema":     schema,
						"policy": map[string]any{
							"allowed_sources": []string{"events"},
							"max_result_rows": req.Limit,
							"max_complexity":  lqlDefaultMaxComplexity,
							"max_parameters":  lqlDefaultMaxParameters,
						},
						"scope": nil,
					})
					if retryErr == nil && retryResp.Error == nil {
						response = retryResp
					} else if retryErr == nil && len(retryResp.Error.Diagnostics) > 0 {
						return ParameterizedPlan{}, &LQLCompileError{Diagnostics: retryResp.Error.Diagnostics}
					}
				}
			}
			if response.Error != nil {
				return ParameterizedPlan{}, &LQLCompileError{Diagnostics: response.Error.Diagnostics}
			}
		}
		if response.Error != nil {
			code := strings.TrimSpace(response.Error.Code)
			message := strings.TrimSpace(response.Error.Message)
			if isLQLClientRPCErrorCode(code) {
				if message == "" {
					message = code
				}
				return ParameterizedPlan{}, NewLQLCompileError(LQLDiagnostic{
					Code:     code,
					Severity: "error",
					Message:  message,
				})
			}
			if message == "" {
				message = code
			}
			if message == "" {
				message = "lql compiler error"
			}
			return ParameterizedPlan{}, NewLQLCompilerUnavailable(errors.New(message))
		}
	}
	var body struct {
		Plan struct {
			SQL        string `json:"sql"`
			Parameters []struct {
				LogicalType string `json:"logical_type"`
				Value       any    `json:"value"`
			} `json:"parameters"`
			OutputSchema []LQLColumn `json:"output_schema"`
		} `json:"plan"`
	}
	decoder := json.NewDecoder(bytes.NewReader(response.Result))
	decoder.UseNumber()
	if err := decoder.Decode(&body); err != nil {
		stderr := w.stderr
		_ = w.killLocked()
		err = wrapLQLStderr(err, stderr)
		w.recordFailureLocked(err)
		return ParameterizedPlan{}, NewLQLCompilerUnavailable(err)
	}
	for index := range body.Plan.OutputSchema {
		if body.Plan.OutputSchema[index].Type == "" {
			body.Plan.OutputSchema[index].Type = body.Plan.OutputSchema[index].FieldType
		}
	}
	args := make([]any, 0, len(body.Plan.Parameters))
	isClickHouse := strings.EqualFold(strings.TrimSpace(req.Target), "clickhouse")
	for index, parameter := range body.Plan.Parameters {
		value := normalizeCompiledParameterValue(parameter.LogicalType, parameter.Value)
		if isClickHouse {
			args = append(args, clickhouse.Named(fmt.Sprintf("p%d", index), value))
		} else {
			args = append(args, value)
		}
	}
	schemaDoc, _ := schema.(*LQLSchemaDocument)
	sql := normalizeLQLPlanForSchema(req.Target, schemaDoc, body.Plan.SQL)
	if strings.EqualFold(strings.TrimSpace(req.Target), "duckdb") {
		sql, args = normalizeDuckDBLQLPlan(sql, args)
	}
	w.restartFailures = 0
	w.restartNotBefore = time.Time{}
	w.lastRestartError = nil
	return ParameterizedPlan{SQL: sql, Args: args, OutputSchema: body.Plan.OutputSchema, Limit: req.Limit}, nil
}

const legacyEventsScanToken = `SELECT * FROM "events"`

// normalizeLQLPlanForSchema adapts legacy lql v0.5.1 compiled SQL (which always
// emits `SELECT * FROM "events"` and logical field names) to the active backend
// physical table, identifier quoting, projected physical columns, and plaintext
// raw JSON extractions declared in schema. Newer lql binaries emit explicit
// physical column scans rather than `SELECT * FROM "events"`, so this is a
// no-op for them.
func normalizeLQLPlanForSchema(target string, schema *LQLSchemaDocument, sql string) string {
	if schema == nil || !strings.Contains(sql, legacyEventsScanToken) {
		return sql
	}
	src, ok := schema.Sources["events"]
	if !ok {
		return sql
	}
	isClickHouse := strings.EqualFold(strings.TrimSpace(target), "clickhouse")
	isPostgres := strings.EqualFold(strings.TrimSpace(target), "postgres") ||
		strings.EqualFold(strings.TrimSpace(target), "postgresql")

	table := strings.TrimSpace(src.Physical)
	if table == "" {
		table = defaultTableForBackend(target)
	}
	qTable := quoteLQLSQLIdent(table, isClickHouse)

	out := sql
	if isClickHouse {
		out = rewriteClickHouseQuotedIdents(out)
	}

	aliases := make([]string, 0)
	for _, field := range src.Fields {
		qLogical := quoteLQLSQLIdent(field.Name, isClickHouse)
		refToken := "q." + qLogical
		if !strings.Contains(out, refToken) {
			continue
		}
		switch field.Physical.Storage {
		case "projection":
			physCol := strings.TrimSpace(field.Physical.Column)
			if physCol == "" || physCol == field.Name {
				continue
			}
			aliases = append(aliases, fmt.Sprintf("%s.%s AS %s", qTable, quoteLQLSQLIdent(physCol, isClickHouse), qLogical))
		case "raw":
			rawCol := strings.TrimSpace(field.Physical.Column)
			if rawCol == "" {
				rawCol = "raw"
			}
			qRawCol := quoteLQLSQLIdent(rawCol, isClickHouse)
			var expr string
			switch {
			case isClickHouse:
				expr = rawExtractClickHouseExpr(qTable, qRawCol, field.Name, field.FieldType)
			case isPostgres:
				expr = rawExtractPostgresExpr(qTable, qRawCol, field.Name, field.FieldType)
			default:
				expr = rawExtractDuckDBExpr(qTable, qRawCol, field.Name, field.FieldType)
			}
			aliases = append(aliases, fmt.Sprintf("%s AS %s", expr, qLogical))
		}
	}

	replacement := "SELECT * FROM " + qTable
	if len(aliases) > 0 {
		replacement = fmt.Sprintf("SELECT *, %s FROM %s", strings.Join(aliases, ", "), qTable)
	}
	return strings.Replace(out, legacyEventsScanToken, replacement, 1)
}

func quoteLQLSQLIdent(name string, clickHouse bool) string {
	if clickHouse {
		return "`" + strings.ReplaceAll(name, "`", "``") + "`"
	}
	return `"` + strings.ReplaceAll(name, `"`, `""`) + `"`
}

func rewriteClickHouseQuotedIdents(sql string) string {
	var b strings.Builder
	b.Grow(len(sql))
	inSingle := false
	for i := 0; i < len(sql); i++ {
		ch := sql[i]
		if inSingle {
			b.WriteByte(ch)
			if ch == '\\' && i+1 < len(sql) {
				i++
				b.WriteByte(sql[i])
			} else if ch == '\'' {
				if i+1 < len(sql) && sql[i+1] == '\'' {
					i++
					b.WriteByte(sql[i])
				} else {
					inSingle = false
				}
			}
			continue
		}
		if ch == '\'' {
			inSingle = true
			b.WriteByte(ch)
			continue
		}
		if ch == 'q' && i+2 < len(sql) && sql[i+1] == '.' && sql[i+2] == '"' {
			end := i + 3
			for end < len(sql) && sql[end] != '"' {
				end++
			}
			if end < len(sql) {
				ident := sql[i+3 : end]
				b.WriteString("q.")
				b.WriteString(quoteLQLSQLIdent(ident, true))
				i = end
				continue
			}
		}
		b.WriteByte(ch)
	}
	return b.String()
}

func rawExtractDuckDBExpr(qTable, qRawCol, fieldName, fieldType string) string {
	escaped := strings.ReplaceAll(fieldName, "'", "''")
	base := fmt.Sprintf("json_extract_string(%s.%s, '$.%s')", qTable, qRawCol, escaped)
	switch strings.ToLower(strings.TrimSpace(fieldType)) {
	case "int", "integer":
		return fmt.Sprintf("CAST(%s AS BIGINT)", base)
	case "float", "decimal":
		return fmt.Sprintf("CAST(%s AS DOUBLE)", base)
	case "bool", "boolean":
		return fmt.Sprintf("CAST(%s AS BOOLEAN)", base)
	case "timestamp":
		return fmt.Sprintf("CAST(%s AS TIMESTAMP)", base)
	default:
		return base
	}
}

func rawExtractPostgresExpr(qTable, qRawCol, fieldName, fieldType string) string {
	var base string
	if strings.Contains(fieldName, ".") {
		parts := strings.Split(fieldName, ".")
		escaped := make([]string, len(parts))
		for i, p := range parts {
			escaped[i] = strings.ReplaceAll(p, "'", "''")
		}
		base = fmt.Sprintf("(%s.%s::jsonb #>> '{%s}')", qTable, qRawCol, strings.Join(escaped, ","))
	} else {
		escaped := strings.ReplaceAll(fieldName, "'", "''")
		base = fmt.Sprintf("(%s.%s::jsonb ->> '%s')", qTable, qRawCol, escaped)
	}
	switch strings.ToLower(strings.TrimSpace(fieldType)) {
	case "int", "integer":
		return fmt.Sprintf("(%s)::bigint", base)
	case "float", "decimal":
		return fmt.Sprintf("(%s)::double precision", base)
	case "bool", "boolean":
		return fmt.Sprintf("(%s)::boolean", base)
	case "timestamp":
		return fmt.Sprintf("(%s)::timestamptz", base)
	default:
		return base
	}
}

func rawExtractClickHouseExpr(qTable, qRawCol, fieldName, fieldType string) string {
	escaped := strings.ReplaceAll(fieldName, "'", "''")
	switch strings.ToLower(strings.TrimSpace(fieldType)) {
	case "int", "integer":
		return fmt.Sprintf("JSONExtractInt(%s.%s, '%s')", qTable, qRawCol, escaped)
	case "float", "decimal":
		return fmt.Sprintf("JSONExtractFloat(%s.%s, '%s')", qTable, qRawCol, escaped)
	case "bool", "boolean":
		return fmt.Sprintf("JSONExtractBool(%s.%s, '%s')", qTable, qRawCol, escaped)
	default:
		return fmt.Sprintf("JSONExtractString(%s.%s, '%s')", qTable, qRawCol, escaped)
	}
}

func isPostStageScopeDiagnostic(diags []LQLDiagnostic) bool {
	for _, d := range diags {
		if d.Code == "LQL102" && (strings.Contains(d.Message, "'collector'") || strings.Contains(d.Message, "'environment'")) {
			return true
		}
	}
	return false
}

// injectInitialStageScope rewrites `from events | ...` into
// `from events | where collector = $__loza_scope_collector ... | ...` using
// bound parameters so aggregate stages (summarize, distinct) still enforce
// server-owned collector/environment isolation before dropping columns.
func injectInitialStageScope(source string, params map[string]QueryValue, scope LQLScope) (string, map[string]QueryValue, bool) {
	trimmed := strings.TrimSpace(source)
	lower := strings.ToLower(trimmed)
	if !strings.HasPrefix(lower, "from events") {
		return "", nil, false
	}
	rest := trimmed[len("from events"):]
	if rest != "" && rest[0] != ' ' && rest[0] != '\t' && rest[0] != '\n' && rest[0] != '\r' && rest[0] != '|' {
		return "", nil, false
	}
	merged := make(map[string]QueryValue, len(params)+2)
	for k, v := range params {
		merged[k] = v
	}
	filter := " | where collector = $__loza_scope_collector"
	merged["__loza_scope_collector"] = QueryValue{Type: "string", Value: scope.Collector}
	if env := strings.TrimSpace(scope.Environment); env != "" {
		filter += " and environment = $__loza_scope_environment"
		merged["__loza_scope_environment"] = QueryValue{Type: "string", Value: env}
	}
	return trimmed[:len("from events")] + filter + rest, merged, true
}

// normalizeDuckDBLQLPlan adapts known lql v0.5.1 DuckDB codegen quirks to the
// collector's DuckDB events table schema:
//  1. `summarize ... by bin(timestamp, ...) | sort bin asc` emits
//     `SELECT time_bucket((? * INTERVAL '...'), q."timestamp"), ... GROUP BY time_bucket((? * INTERVAL '...'), q."timestamp") ... ORDER BY q."bin"`.
//     DuckDB requires the SELECT expression to be aliased `AS "bin"` and rejects
//     two distinct `?` placeholders for the SELECT vs GROUP BY expressions, so we
//     alias it `AS "bin"`, rewrite the duplicate GROUP BY expression to `"bin"`,
//     and drop the corresponding duplicate bound argument.
//  2. Canonical dotted fields such as `error.type` and `error.stack` are mapped
//     to their projected `error_type` and `error_stack` columns in duckdb.schema.
//  3. DuckDB's `NOW()` returns `TIMESTAMPTZ`, which rejects `NOW() - (? * INTERVAL ...)`
//     binder arithmetic; cast to `TIMESTAMP` so relative time windows execute cleanly.
func normalizeDuckDBLQLPlan(sql string, args []any) (string, []any) {
	out := strings.ReplaceAll(sql, "NOW()", "CAST(NOW() AS TIMESTAMP)")
	outArgs := args
	if tbStart := strings.Index(out, "time_bucket("); tbStart >= 0 && !strings.Contains(out, `AS "bin"`) {
		gbCheck := strings.Index(out, "GROUP BY ")
		if gbCheck < 0 || tbStart < gbCheck {
			sub := out[tbStart:]
			depth := 0
			end := -1
			for i := 0; i < len(sub); i++ {
				switch sub[i] {
				case '(':
					depth++
				case ')':
					depth--
					if depth == 0 {
						end = i + 1
					}
				}
				if end > 0 {
					break
				}
			}
			if end > 0 {
				bucketExpr := sub[:end]
				insertAt := tbStart + end
				out = out[:insertAt] + ` AS "bin"` + out[insertAt:]
				// Replace duplicate GROUP BY time_bucket(...) with GROUP BY "bin" and drop its ? arg.
				if gbIdx := strings.Index(out, "GROUP BY "); gbIdx >= 0 {
					afterGB := out[gbIdx:]
					if exprPos := strings.Index(afterGB, bucketExpr); exprPos >= 0 {
						absPos := gbIdx + exprPos
						placeholderCount := strings.Count(bucketExpr, "?")
						argIndex := strings.Count(out[:absPos], "?")
						out = out[:absPos] + `"bin"` + out[absPos+len(bucketExpr):]
						if placeholderCount > 0 && argIndex+placeholderCount <= len(outArgs) {
							nextArgs := make([]any, 0, len(outArgs)-placeholderCount)
							nextArgs = append(nextArgs, outArgs[:argIndex]...)
							nextArgs = append(nextArgs, outArgs[argIndex+placeholderCount:]...)
							outArgs = nextArgs
						}
					}
				}
			}
		}
	}
	for _, dotted := range []struct {
		ident string
		col   string
	}{
		{ident: `q."error.type"`, col: `q."error_type"`},
		{ident: `q."error.stack"`, col: `q."error_stack"`},
	} {
		if !strings.Contains(out, dotted.ident) {
			continue
		}
		colName := strings.TrimPrefix(dotted.ident, "q.")
		out = strings.ReplaceAll(out, "SELECT "+dotted.ident+",", "SELECT "+dotted.col+" AS "+colName+",")
		out = strings.ReplaceAll(out, dotted.ident, dotted.col)
	}
	// 4. lql v0.5.1 emits `quantile_cont(?, q."col")` with reversed arguments and
	//    a non-constant placeholder; DuckDB requires `quantile_cont(q."col", <const>)`.
	for {
		idx := strings.Index(out, "quantile_cont(?, ")
		if idx < 0 {
			break
		}
		argStart := idx + len("quantile_cont(?, ")
		depth := 1
		end := -1
		for i := argStart; i < len(out); i++ {
			switch out[i] {
			case '(':
				depth++
			case ')':
				depth--
				if depth == 0 {
					end = i
				}
			}
			if end >= 0 {
				break
			}
		}
		if end < 0 {
			break
		}
		expr := out[argStart:end]
		argIdx := strings.Count(out[:idx+len("quantile_cont(")], "?")
		if argIdx >= len(outArgs) {
			break
		}
		qVal, ok := outArgs[argIdx].(float64)
		if !ok || qVal < 0 || qVal > 1 {
			break
		}
		replacement := fmt.Sprintf("quantile_cont(%s, %g)", expr, qVal)
		out = out[:idx] + replacement + out[end+1:]
		nextArgs := make([]any, 0, len(outArgs)-1)
		nextArgs = append(nextArgs, outArgs[:argIdx]...)
		nextArgs = append(nextArgs, outArgs[argIdx+1:]...)
		outArgs = nextArgs
	}
	return out, outArgs
}

// normalizeCompiledParameterValue converts JSON-decoded numbers (json.Number
// or float64) into int64 when the LQL compiler declares an integer or duration
// binding, so strict typed drivers (such as DuckDB interval arithmetic and
// ClickHouse Int64 placeholders) bind natively without float64 precision loss.
func normalizeCompiledParameterValue(logicalType string, value any) any {
	switch v := value.(type) {
	case json.Number:
		switch strings.ToLower(strings.TrimSpace(logicalType)) {
		case "int", "integer", "duration":
			if iv, err := v.Int64(); err == nil {
				return iv
			}
			if fv, err := v.Float64(); err == nil {
				return fv
			}
		case "float", "decimal":
			if fv, err := v.Float64(); err == nil {
				return fv
			}
		default:
			if iv, err := v.Int64(); err == nil {
				return iv
			}
			if fv, err := v.Float64(); err == nil {
				return fv
			}
		}
		return v.String()
	case float64:
		switch strings.ToLower(strings.TrimSpace(logicalType)) {
		case "int", "integer", "duration":
			if !math.IsNaN(v) && !math.IsInf(v, 0) && math.Trunc(v) == v {
				return int64(v)
			}
		}
	}
	return value
}

func (w *lqlStdioWorker) close() error {
	w.closed.Store(true)
	// Terminate any active subprocess immediately so an in-flight requestLocked
	// holding w.mu unblocks through readerDone instead of waiting for timeout.
	w.procMu.Lock()
	if w.activeStdin != nil {
		_ = w.activeStdin.Close()
	}
	if w.activeCmd != nil && w.activeCmd.Process != nil {
		_ = w.activeCmd.Process.Kill()
	}
	w.procMu.Unlock()

	w.mu.Lock()
	defer w.mu.Unlock()
	return w.killLocked()
}

func (w *lqlStdioWorker) killLocked() error {
	w.procMu.Lock()
	w.activeCmd = nil
	w.activeStdin = nil
	w.procMu.Unlock()

	stdin, cmd := w.stdin, w.cmd
	w.cmd, w.stdin, w.stdout, w.stderr = nil, nil, nil, nil
	if stdin != nil {
		_ = stdin.Close()
	}
	if cmd == nil {
		return nil
	}
	if cmd.Process != nil {
		_ = cmd.Process.Kill()
	}
	return cmd.Wait()
}

func (w *lqlStdioWorker) recordFailureLocked(err error) {
	w.restartFailures++
	w.lastRestartError = err
	w.restartNotBefore = time.Now().Add(lqlRestartBackoff(w.restartFailures))
}

func (w *lqlStdioWorker) ensureStartedLocked(ctx context.Context) error {
	if w.closed.Load() {
		return errors.New("lql compiler closed")
	}
	if w.cmd != nil && w.stdin != nil && w.stdout != nil {
		if !w.isReaderDoneLocked() {
			return nil
		}
		_ = w.killLocked()
	}
	if wait := time.Until(w.restartNotBefore); wait > 0 {
		return fmt.Errorf("lql compiler restart backoff active: %w", w.lastRestartError)
	}
	startCtx := ctx
	cancel := func() {}
	if w.startupTimeout > 0 {
		startCtx, cancel = context.WithTimeout(ctx, w.startupTimeout)
	}
	defer cancel()
	if err := w.startLocked(startCtx); err != nil {
		w.recordFailureLocked(err)
		return err
	}
	return nil
}

func (c *lqlStdioWorker) isReaderDoneLocked() bool {
	if c.readerDone == nil {
		return false
	}
	select {
	case <-c.readerDone:
		return true
	default:
		return false
	}
}

func (c *lqlStdioWorker) undrainedCount() int {
	c.pendingMu.Lock()
	defer c.pendingMu.Unlock()
	return len(c.outstanding)
}

func (c *lqlStdioWorker) setReaderErr(err error) {
	c.pendingMu.Lock()
	if c.readerErr == nil {
		c.readerErr = err
	}
	c.pendingMu.Unlock()
}

func lqlRestartBackoff(failures uint) time.Duration {
	delay := 100 * time.Millisecond
	for attempt := uint(1); attempt < failures && delay < 5*time.Second; attempt++ {
		delay *= 2
	}
	if delay > 5*time.Second {
		return 5 * time.Second
	}
	return delay
}

type lqlRPCResponse struct {
	ID     int64           `json:"id"`
	Result json.RawMessage `json:"result"`
	Error  *struct {
		Code        string          `json:"code"`
		Message     string          `json:"message"`
		Diagnostics []LQLDiagnostic `json:"diagnostics"`
	} `json:"error"`
}

type lqlRPCResult struct {
	response lqlRPCResponse
	err      error
}

// startReaderLocked launches the single goroutine that reads the subprocess
// stdout for the lifetime of the current process. Callers must hold w.mu.
func (w *lqlStdioWorker) startReaderLocked() {
	done := make(chan struct{})
	w.readerDone = done
	w.pendingMu.Lock()
	w.outstanding = nil
	w.readerErr = nil
	w.pendingMu.Unlock()
	reader := w.stdout
	maxLineBytes := w.maxStdoutLineBytes
	if maxLineBytes <= 0 {
		maxLineBytes = lqlMaxStdoutLineBytes
	}
	go w.readLoop(reader, done, maxLineBytes)
}

// readLoop continuously drains stdout and routes each response to the request
// waiting for it. It never stops on cancellation: a response for a request
// that has already returned simply has no pending channel and is discarded.
// Pipe EOF or malformed JSON stops the reader so the worker is killed and
// restarted cleanly.
func (w *lqlStdioWorker) readLoop(reader *bufio.Reader, done chan struct{}, maxLineBytes int) {
	w.activeReaders.Add(1)
	defer w.activeReaders.Add(-1)
	defer close(done)
	for {
		line, err := readLineBounded(reader, maxLineBytes)
		if err != nil {
			w.setReaderErr(err)
			// readerDone unblocks every waiter for this subprocess generation.
			return
		}
		var response lqlRPCResponse
		if err := json.Unmarshal(line, &response); err != nil {
			w.setReaderErr(fmt.Errorf("malformed lql response: %w", err))
			return
		}
		w.deliver(response)
	}
}

// deliver hands a response to the matching pending request. When the protocol
// variant omits the response id, responses are matched to request IDs in issue
// order; a cancelled request has no pending channel, so its late response is
// discarded instead of being misrouted to a later request.
func (w *lqlStdioWorker) deliver(response lqlRPCResponse) {
	w.pendingMu.Lock()
	defer w.pendingMu.Unlock()
	if response.ID != 0 {
		w.removeOutstanding(response.ID)
		if ch, ok := w.pending[response.ID]; ok {
			delete(w.pending, response.ID)
			ch <- lqlRPCResult{response: response}
		}
		return
	}
	if len(w.outstanding) == 0 {
		return
	}
	id := w.outstanding[0]
	w.outstanding = w.outstanding[1:]
	if ch, ok := w.pending[id]; ok {
		delete(w.pending, id)
		ch <- lqlRPCResult{response: response}
	}
}

// removeOutstanding drops an id from the issue-order queue. Called with
// pendingMu held.
func (w *lqlStdioWorker) removeOutstanding(id int64) {
	for index, queued := range w.outstanding {
		if queued == id {
			w.outstanding = append(w.outstanding[:index], w.outstanding[index+1:]...)
			return
		}
	}
}

func (w *lqlStdioWorker) requestLocked(ctx context.Context, method string, params any) (lqlRPCResponse, error) {
	if err := ctx.Err(); err != nil {
		return lqlRPCResponse{}, err
	}
	w.nextID++
	id := w.nextID
	request := map[string]any{"id": id, "method": method, "protocol_version": w.protocol, "language_version": w.language, "params": params}
	line, err := json.Marshal(request)
	if err != nil {
		return lqlRPCResponse{}, err
	}
	// Register the pending request before writing so the shared reader can
	// deliver a fast reply without racing this registration.
	resultCh := make(chan lqlRPCResult, 1)
	readerDone := w.readerDone
	w.pendingMu.Lock()
	if w.pending == nil {
		w.pending = make(map[int64]chan lqlRPCResult)
	}
	w.pending[id] = resultCh
	w.outstanding = append(w.outstanding, id)
	w.pendingMu.Unlock()
	defer func() {
		w.pendingMu.Lock()
		delete(w.pending, id)
		w.pendingMu.Unlock()
	}()

	if _, err := w.stdin.Write(append(line, '\n')); err != nil {
		return lqlRPCResponse{}, err
	}
	select {
	case <-ctx.Done():
		return lqlRPCResponse{}, ctx.Err()
	case <-readerDone:
		w.pendingMu.Lock()
		readerErr := w.readerErr
		w.pendingMu.Unlock()
		if readerErr != nil && !errors.Is(readerErr, io.EOF) {
			return lqlRPCResponse{}, fmt.Errorf("lql stdio reader stopped: %w", readerErr)
		}
		return lqlRPCResponse{}, errors.New("lql stdio reader stopped")
	case res := <-resultCh:
		return res.response, res.err
	}
}

package main

import (
	"bufio"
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
	var activeSchema *LQLSchemaDocument
	target := strings.ToLower(strings.TrimSpace(req.Target))
	if req.Schema != nil {
		schema = req.Schema
		activeSchema = req.Schema
	} else if (target == "" || target == "duckdb") && w.schema != nil {
		schema = w.schema
		activeSchema = w.schema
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
	usedInitialStageScope := false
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
						usedInitialStageScope = true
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
	type lqlCompileResultBody struct {
		Plan struct {
			SQL        string `json:"sql"`
			Parameters []struct {
				LogicalType string `json:"logical_type"`
				Value       any    `json:"value"`
			} `json:"parameters"`
			OutputSchema []LQLColumn `json:"output_schema"`
		} `json:"plan"`
	}
	var body lqlCompileResultBody
	if err := json.Unmarshal(response.Result, &body); err != nil {
		stderr := w.stderr
		_ = w.killLocked()
		err = wrapLQLStderr(err, stderr)
		w.recordFailureLocked(err)
		return ParameterizedPlan{}, NewLQLCompilerUnavailable(err)
	}
	isClickHouse := strings.EqualFold(strings.TrimSpace(req.Target), "clickhouse")
	if strings.TrimSpace(req.Scope.Collector) != "" && hasLegacyUnaliasedEventsScan(body.Plan.SQL) {
		if !usedInitialStageScope {
			scopedSource, scopedParams, ok := injectInitialStageScope(source, req.Parameters, req.Scope)
			if !ok {
				return ParameterizedPlan{}, NewLQLCompileError(LQLDiagnostic{
					Code:     "invalid_scope",
					Severity: "error",
					Message:  "lql schema bridge: cannot enforce trusted initial-stage scope before user transformations on legacy query",
				})
			}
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
			if retryErr != nil {
				if (errors.Is(retryErr, context.Canceled) || errors.Is(retryErr, context.DeadlineExceeded)) &&
					!w.isReaderDoneLocked() &&
					w.undrainedCount() <= maxLQLUndrainedResponses {
					return ParameterizedPlan{}, NewLQLCompilerUnavailable(retryErr)
				}
				stderr := w.stderr
				_ = w.killLocked()
				retryErr = wrapLQLStderr(retryErr, stderr)
				w.recordFailureLocked(retryErr)
				return ParameterizedPlan{}, NewLQLCompilerUnavailable(retryErr)
			}
			if retryResp.Error != nil {
				if len(retryResp.Error.Diagnostics) > 0 {
					return ParameterizedPlan{}, &LQLCompileError{Diagnostics: retryResp.Error.Diagnostics}
				}
				code := strings.TrimSpace(retryResp.Error.Code)
				message := strings.TrimSpace(retryResp.Error.Message)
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
			body = lqlCompileResultBody{}
			if err := json.Unmarshal(retryResp.Result, &body); err != nil {
				stderr := w.stderr
				_ = w.killLocked()
				err = wrapLQLStderr(err, stderr)
				w.recordFailureLocked(err)
				return ParameterizedPlan{}, NewLQLCompilerUnavailable(err)
			}
		}
		if err := verifyLegacyInitialStageScope(body.Plan.SQL, req.Scope, isClickHouse); err != nil {
			return ParameterizedPlan{}, NewLQLCompileError(LQLDiagnostic{
				Code:     "invalid_scope",
				Severity: "error",
				Message:  err.Error(),
			})
		}
	}
	for index := range body.Plan.OutputSchema {
		if body.Plan.OutputSchema[index].Type == "" {
			body.Plan.OutputSchema[index].Type = body.Plan.OutputSchema[index].FieldType
		}
	}
	args := make([]any, 0, len(body.Plan.Parameters))
	for index, parameter := range body.Plan.Parameters {
		value := normalizeCompiledParameterValue(parameter.LogicalType, parameter.Value)
		if isClickHouse {
			args = append(args, clickhouse.Named(fmt.Sprintf("p%d", index), value))
		} else {
			args = append(args, value)
		}
	}
	sql := body.Plan.SQL
	if activeSchema != nil {
		adaptedSQL, err := adaptLegacyLQLPlanToSchema(sql, target, activeSchema, body.Plan.OutputSchema, req.Scope)
		if err != nil {
			return ParameterizedPlan{}, NewLQLCompileError(LQLDiagnostic{
				Code:     "invalid_schema",
				Severity: "error",
				Message:  err.Error(),
			})
		}
		sql = adaptedSQL
	}
	if strings.EqualFold(strings.TrimSpace(req.Target), "duckdb") {
		sql, args = normalizeDuckDBLQLPlan(sql, args)
	}
	w.restartFailures = 0
	w.restartNotBefore = time.Time{}
	w.lastRestartError = nil
	return ParameterizedPlan{SQL: sql, Args: args, OutputSchema: body.Plan.OutputSchema, Limit: req.Limit}, nil
}

func isPostStageScopeDiagnostic(diags []LQLDiagnostic) bool {
	for _, d := range diags {
		if d.Code == "LQL102" && (strings.Contains(d.Message, "'collector'") || strings.Contains(d.Message, "'environment'")) {
			return true
		}
	}
	return false
}

// injectInitialStageScope rewrites `[# comments] from <ws> events [| ...]` into
// `[# comments] from <ws> events | where collector = $<col> [and environment = $<env>] [| ...]`
// using collision-free bound parameters so server-owned collector/environment
// isolation is always evaluated directly on the base events source before any
// user-controlled stage (extend, project, summarize, distinct, etc.).
func injectInitialStageScope(source string, params map[string]QueryValue, scope LQLScope) (string, map[string]QueryValue, bool) {
	pos := skipLQLWhitespaceAndComments(source, 0)
	if len(source)-pos < len("from") || !strings.EqualFold(source[pos:pos+len("from")], "from") {
		return "", nil, false
	}
	afterFrom := pos + len("from")
	if afterFrom >= len(source) || !isSQLWhitespace(source[afterFrom]) {
		return "", nil, false
	}
	evStart := skipLQLWhitespaceAndComments(source, afterFrom)
	if len(source)-evStart < len("events") || !strings.EqualFold(source[evStart:evStart+len("events")], "events") {
		return "", nil, false
	}
	insertAt := evStart + len("events")
	if insertAt < len(source) && isSQLWordChar(source[insertAt]) {
		return "", nil, false
	}
	nextToken := skipLQLWhitespaceAndComments(source, insertAt)
	if nextToken < len(source) && source[nextToken] != '|' {
		return "", nil, false
	}

	merged := make(map[string]QueryValue, len(params)+2)
	for k, v := range params {
		merged[k] = v
	}
	collectorParam := allocateScopeParamName("__loza_scope_collector", source, merged)
	filter := " | where collector = $" + collectorParam
	merged[collectorParam] = QueryValue{Type: "string", Value: scope.Collector}
	if env := strings.TrimSpace(scope.Environment); env != "" {
		envParam := allocateScopeParamName("__loza_scope_environment", source, merged)
		filter += " and environment = $" + envParam
		merged[envParam] = QueryValue{Type: "string", Value: env}
	}
	return source[:insertAt] + filter + source[insertAt:], merged, true
}

func skipLQLWhitespaceAndComments(s string, i int) int {
	for i < len(s) {
		if isSQLWhitespace(s[i]) {
			i++
			continue
		}
		if s[i] == '#' {
			for i < len(s) && s[i] != '\n' {
				i++
			}
			continue
		}
		break
	}
	return i
}

func allocateScopeParamName(base string, source string, params map[string]QueryValue) string {
	candidate := base
	for suffix := 1; ; suffix++ {
		if _, exists := params[candidate]; !exists && !strings.Contains(source, "$"+candidate) {
			return candidate
		}
		candidate = fmt.Sprintf("%s_%d", base, suffix)
	}
}

// verifyLegacyInitialStageScope verifies that every unquoted legacy base scan
// `(SELECT * FROM "events") AS q` in a scoped plan is immediately followed by a
// WHERE clause enforcing the trusted collector (and optional environment)
// predicate before any user-controlled projection, extend, or aggregation stage.
func verifyLegacyInitialStageScope(sql string, scope LQLScope, clickhouseEscapes bool) error {
	scopedCollector := strings.TrimSpace(scope.Collector) != ""
	scopedEnvironment := strings.TrimSpace(scope.Environment) != ""
	if !scopedCollector {
		return nil
	}
	positions := findUnquotedTokenPositions(sql, legacyEventsBaseScanToken, clickhouseEscapes)
	if len(positions) == 0 {
		return nil
	}
	for _, pos := range positions {
		after := strings.TrimLeft(sql[pos+len(legacyEventsBaseScanToken):], " \t\r\n")
		if len(after) < len("WHERE")+1 || !strings.EqualFold(after[:len("WHERE")], "WHERE") || (!isSQLWhitespace(after[len("WHERE")]) && after[len("WHERE")] != '(') {
			return errors.New("lql schema bridge: legacy scoped plan does not apply trusted scope directly on base events scan")
		}
		pred := extractWhereClauseAtDepthZero(after[len("WHERE"):], clickhouseEscapes)
		if len(findUnquotedTokenPositions(pred, `q."collector" = `, clickhouseEscapes)) == 0 &&
			len(findUnquotedTokenPositions(pred, "q.`collector` = ", clickhouseEscapes)) == 0 {
			return errors.New("lql schema bridge: legacy scoped plan missing collector predicate on base events scan")
		}
		if scopedEnvironment {
			if len(findUnquotedTokenPositions(pred, `q."environment" = `, clickhouseEscapes)) == 0 &&
				len(findUnquotedTokenPositions(pred, "q.`environment` = ", clickhouseEscapes)) == 0 {
				return errors.New("lql schema bridge: legacy scoped plan missing environment predicate on base events scan")
			}
		}
		if hasTopLevelSQLOr(pred, clickhouseEscapes) {
			return errors.New("lql schema bridge: legacy scoped plan contains unexpected OR in base scope predicate")
		}
	}
	return nil
}

func extractWhereClauseAtDepthZero(s string, clickhouseEscapes bool) string {
	depth := 0
	inSingle := false
	for i := 0; i < len(s); i++ {
		if inSingle {
			if clickhouseEscapes && s[i] == '\\' && i+1 < len(s) {
				i++
				continue
			}
			if s[i] == '\'' {
				if i+1 < len(s) && s[i+1] == '\'' {
					i++
					continue
				}
				inSingle = false
			}
			continue
		}
		switch s[i] {
		case '\'':
			inSingle = true
		case '(':
			depth++
		case ')':
			if depth == 0 {
				return s[:i]
			}
			depth--
		}
	}
	return s
}

func hasTopLevelSQLOr(pred string, clickhouseEscapes bool) bool {
	inSingle := false
	for i := 0; i < len(pred); i++ {
		if inSingle {
			if clickhouseEscapes && pred[i] == '\\' && i+1 < len(pred) {
				i++
				continue
			}
			if pred[i] == '\'' {
				if i+1 < len(pred) && pred[i+1] == '\'' {
					i++
					continue
				}
				inSingle = false
			}
			continue
		}
		if pred[i] == '\'' {
			inSingle = true
			continue
		}
		if isSQLWordChar(pred[i]) {
			start := i
			for i+1 < len(pred) && isSQLWordChar(pred[i+1]) {
				i++
			}
			if strings.EqualFold(pred[start:i+1], "OR") {
				return true
			}
		}
	}
	return false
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
	if hasLegacyUnaliasedEventsScan(out) {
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
			out = rewriteLegacyDottedColumn(out, dotted.ident, dotted.col, colName)
		}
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

const legacyEventsBaseScanToken = `(SELECT * FROM "events") AS q`

func hasLegacyUnaliasedEventsScan(sql string) bool {
	return len(findUnquotedTokenPositions(sql, legacyEventsBaseScanToken, false)) > 0
}

// adaptLegacyLQLPlanToSchema bridges pinned LQL v0.5.1 SQL plans—which validate
// against params.schema but always emit a hardcoded `(SELECT * FROM "events") AS q`
// base scan—to the requested physical table, projected columns, plaintext raw
// extractions (when permitted by the schema), and target-specific identifier
// quoting. Schema-aware LQL compilers (such as LQL #180+) emit their own
// physical base scan and pass through unchanged. Zero SQL bind parameters are
// added, removed, or reordered.
//
// Trusted ownership scope fallback for plaintext raw schemas:
// The canonical `collector` field is declared structured/object in
// buildLQLSchemaDocument, whereas legacy v0.5.1 scope predicates compare
// `q."collector"` against the trusted collector slug string.
//   - Recommended fallback: project physical `collector` (and `environment`)
//     columns with storage="projection" (as done by withOwnershipProjections).
//   - When `collector` is storage="raw" and scope.Collector is set:
//   - If the query output projects `collector` (explicitly or via SELECT *),
//     the bridge fails closed because a single `q."collector"` base-scan
//     column cannot safely preserve both object projection and string-slug
//     scope comparison.
//   - If the query output omits `collector` (only referencing it in the scope
//     predicate), the bridge projects `q."collector"` with a string-only raw
//     JSON guard so raw string collector slugs match while raw object-shaped
//     collector values evaluate to NULL without raising JSON conversion errors.
func adaptLegacyLQLPlanToSchema(sql string, target string, schema *LQLSchemaDocument, outputSchema []LQLColumn, scope LQLScope) (string, error) {
	if schema == nil {
		return sql, nil
	}
	eventsSrc, ok := schema.Sources["events"]
	if !ok {
		return sql, nil
	}
	normalizedTarget := normalizeLQLTarget(target)
	clickhouseEscapes := normalizedTarget == "clickhouse"
	positions := findUnquotedTokenPositions(sql, legacyEventsBaseScanToken, clickhouseEscapes)
	if len(positions) == 0 {
		return sql, nil
	}
	if !isSafeLQLSchemaName(eventsSrc.Physical) {
		return "", fmt.Errorf("lql schema bridge: unsafe physical table name %q", eventsSrc.Physical)
	}

	needed := collectReferencedLogicalFields(sql, eventsSrc.Fields, outputSchema, clickhouseEscapes)
	quotedTable := quoteLQLIdentifier(eventsSrc.Physical, normalizedTarget)
	scopedCollector := strings.TrimSpace(scope.Collector) != ""
	scopedEnvironment := strings.TrimSpace(scope.Environment) != ""
	collectorInOutput := isFieldInQueryOutput(sql, collectorOwnershipColumn, outputSchema, clickhouseEscapes)
	sawCollectorField := false
	sawEnvironmentField := false

	selectExprs := make([]string, 0, len(eventsSrc.Fields))
	for _, field := range eventsSrc.Fields {
		if field.Name == collectorOwnershipColumn {
			sawCollectorField = true
		}
		if field.Name == environmentOwnershipColumn {
			sawEnvironmentField = true
		}
		if !needed[field.Name] {
			continue
		}
		if !isValidLQLFieldName(field.Name) || !isSafeLQLSchemaName(field.Name) {
			return "", fmt.Errorf("lql schema bridge: invalid logical field name %q", field.Name)
		}
		if !isValidLQLIdent(field.Physical.Column) || !isSafeLQLSchemaName(field.Physical.Column) {
			return "", fmt.Errorf("lql schema bridge: invalid physical column name %q", field.Physical.Column)
		}
		var (
			expr string
			err  error
		)
		if field.Name == collectorOwnershipColumn && scopedCollector && strings.EqualFold(strings.TrimSpace(field.Physical.Storage), "raw") {
			if collectorInOutput {
				return "", fmt.Errorf(
					"lql schema bridge: scoped query projects %q while schema declares it as raw %q (structured=%t); cannot safely preserve both object projection and trusted collector-slug scope predicate—project physical %q column (storage=\"projection\") or omit %q from query output",
					collectorOwnershipColumn, field.FieldType, field.Structured, collectorOwnershipColumn, collectorOwnershipColumn,
				)
			}
			expr = buildLegacyRawCollectorScopeExpr(quotedTable, field.Physical.Column, normalizedTarget)
		} else {
			expr, err = buildLegacyBaseScanFieldExpr(quotedTable, field, normalizedTarget)
			if err != nil {
				return "", err
			}
		}
		selectExprs = append(selectExprs, expr)
	}
	if scopedCollector && !sawCollectorField {
		return "", fmt.Errorf("lql schema bridge: scoped query requires %q field in schema", collectorOwnershipColumn)
	}
	if scopedEnvironment && !sawEnvironmentField {
		return "", fmt.Errorf("lql schema bridge: scoped query requires %q field in schema", environmentOwnershipColumn)
	}

	var baseScan string
	if len(selectExprs) == 0 {
		baseScan = fmt.Sprintf("(SELECT 1 FROM %s) AS q", quotedTable)
	} else {
		baseScan = fmt.Sprintf("(SELECT %s FROM %s) AS q", strings.Join(selectExprs, ", "), quotedTable)
	}

	var b strings.Builder
	b.Grow(len(sql) + len(positions)*len(baseScan))
	last := 0
	for _, pos := range positions {
		b.WriteString(sql[last:pos])
		b.WriteString(baseScan)
		last = pos + len(legacyEventsBaseScanToken)
	}
	b.WriteString(sql[last:])
	return b.String(), nil
}

func normalizeLQLTarget(target string) string {
	switch strings.ToLower(strings.TrimSpace(target)) {
	case "clickhouse":
		return "clickhouse"
	case "postgres", "postgresql":
		return "postgres"
	default:
		return "duckdb"
	}
}

func quoteLQLIdentifier(name string, target string) string {
	if target == "clickhouse" {
		return "`" + strings.ReplaceAll(name, "`", "``") + "`"
	}
	return `"` + strings.ReplaceAll(name, `"`, `""`) + `"`
}

func escapeSQLStringLiteral(value string, target string) string {
	if target == "clickhouse" {
		var b strings.Builder
		b.Grow(len(value))
		for i := 0; i < len(value); i++ {
			switch value[i] {
			case '\\':
				b.WriteString(`\\`)
			case '\'':
				b.WriteString(`\'`)
			case '\n':
				b.WriteString(`\n`)
			case '\r':
				b.WriteString(`\r`)
			case '\t':
				b.WriteString(`\t`)
			case 0:
				b.WriteString(`\0`)
			default:
				b.WriteByte(value[i])
			}
		}
		return b.String()
	}
	return strings.ReplaceAll(value, "'", "''")
}

func isLQLArrayFieldType(fieldType string) bool {
	return fieldType == "array" || strings.HasPrefix(fieldType, "array<")
}

func isFieldInQueryOutput(sql string, fieldName string, outputSchema []LQLColumn, clickhouseEscapes bool) bool {
	if len(findUnquotedTokenPositions(sql, "q.*", clickhouseEscapes)) > 0 {
		return true
	}
	for _, col := range outputSchema {
		if col.Name == fieldName {
			return true
		}
	}
	return false
}

// buildLegacyRawCollectorScopeExpr extracts the top-level raw JSON "collector"
// value only when it is a JSON string so legacy string-slug scope predicates
// (`q."collector" = <slug>`) match stamped raw string collectors while raw
// object-shaped collector values evaluate to NULL without JSON conversion errors.
func buildLegacyRawCollectorScopeExpr(quotedTable string, rawColumn string, target string) string {
	rawRef := quotedTable + "." + quoteLQLIdentifier(rawColumn, target)
	quotedAlias := quoteLQLIdentifier(collectorOwnershipColumn, target)
	switch target {
	case "clickhouse":
		return fmt.Sprintf("if(JSONType(%s, 'collector') = 'String', JSONExtractString(%s, 'collector'), NULL) AS %s", rawRef, rawRef, quotedAlias)
	case "postgres":
		jsonbRef := rawRef + "::jsonb"
		return fmt.Sprintf("CASE WHEN jsonb_typeof(%s -> 'collector') = 'string' THEN (%s ->> 'collector') END AS %s", jsonbRef, jsonbRef, quotedAlias)
	default:
		return fmt.Sprintf("CASE WHEN json_valid(%s) THEN CASE WHEN json_type(json_extract(%s, '$.collector')) = 'VARCHAR' THEN json_extract_string(%s, '$.collector') END END AS %s", rawRef, rawRef, rawRef, quotedAlias)
	}
}

func buildLegacyBaseScanFieldExpr(quotedTable string, field LQLSchemaField, target string) (string, error) {
	quotedCol := quoteLQLIdentifier(field.Physical.Column, target)
	quotedAlias := quoteLQLIdentifier(field.Name, target)
	if !strings.EqualFold(strings.TrimSpace(field.Physical.Storage), "raw") {
		return fmt.Sprintf("%s.%s AS %s", quotedTable, quotedCol, quotedAlias), nil
	}

	rawRef := quotedTable + "." + quotedCol
	fieldType := strings.ToLower(strings.TrimSpace(field.FieldType))
	switch target {
	case "clickhouse":
		segments := strings.Split(field.Name, ".")
		escaped := make([]string, len(segments))
		for i, seg := range segments {
			escaped[i] = "'" + escapeSQLStringLiteral(seg, target) + "'"
		}
		segArgs := strings.Join(escaped, ", ")
		switch {
		case field.Structured || fieldType == "object":
			return fmt.Sprintf("if(JSONType(%s, %s) = 'Object', JSONExtractRaw(%s, %s), NULL) AS %s", rawRef, segArgs, rawRef, segArgs, quotedAlias), nil
		case isLQLArrayFieldType(fieldType):
			// ClickHouse does not support Nullable(Array(...)) and JSONExtractArrayRaw
			// silently collapses missing keys, JSON null, and non-array values into [].
			// Fail closed rather than breaking declared nullable array semantics.
			return "", fmt.Errorf("lql schema bridge: unsupported raw array field %q (%q) for target %q: ClickHouse cannot represent nullable arrays or distinguish missing/null/non-array raw JSON values from empty arrays []; project this field as a physical column (storage=\"projection\") instead", field.Name, field.FieldType, target)
		case fieldType == "dynamic":
			return fmt.Sprintf("if(JSONType(%s, %s) = 'Null', NULL, if(JSONType(%s, %s) = 'String', JSONExtractString(%s, %s), JSONExtractRaw(%s, %s))) AS %s", rawRef, segArgs, rawRef, segArgs, rawRef, segArgs, rawRef, segArgs, quotedAlias), nil
		case fieldType == "string":
			return fmt.Sprintf("JSONExtract(%s, %s, 'Nullable(String)') AS %s", rawRef, segArgs, quotedAlias), nil
		case fieldType == "int":
			return fmt.Sprintf("JSONExtract(%s, %s, 'Nullable(Int64)') AS %s", rawRef, segArgs, quotedAlias), nil
		case fieldType == "float":
			return fmt.Sprintf("JSONExtract(%s, %s, 'Nullable(Float64)') AS %s", rawRef, segArgs, quotedAlias), nil
		case fieldType == "bool":
			return fmt.Sprintf("JSONExtract(%s, %s, 'Nullable(Bool)') AS %s", rawRef, segArgs, quotedAlias), nil
		default:
			return "", fmt.Errorf("lql schema bridge: unsupported raw field %q with field_type %q for target %q; project this field as a physical column (storage=\"projection\") instead", field.Name, field.FieldType, target)
		}
	case "postgres":
		jsonbRef := rawRef + "::jsonb"
		segments := strings.Split(field.Name, ".")
		var jsonPath strings.Builder
		jsonPath.WriteString(jsonbRef)
		for _, seg := range segments {
			jsonPath.WriteString(" -> '")
			jsonPath.WriteString(escapeSQLStringLiteral(seg, target))
			jsonPath.WriteByte('\'')
		}
		var textPath strings.Builder
		textPath.WriteByte('(')
		textPath.WriteString(jsonbRef)
		for i, seg := range segments {
			if i == len(segments)-1 {
				textPath.WriteString(" ->> '")
			} else {
				textPath.WriteString(" -> '")
			}
			textPath.WriteString(escapeSQLStringLiteral(seg, target))
			textPath.WriteByte('\'')
		}
		textPath.WriteByte(')')
		jsonExpr := "(" + jsonPath.String() + ")"
		textExpr := textPath.String()
		switch {
		case field.Structured || fieldType == "object":
			return fmt.Sprintf("CASE WHEN jsonb_typeof(%s) = 'object' THEN %s END AS %s", jsonPath.String(), jsonExpr, quotedAlias), nil
		case isLQLArrayFieldType(fieldType):
			return fmt.Sprintf("CASE WHEN jsonb_typeof(%s) = 'array' THEN ARRAY(SELECT elem FROM jsonb_array_elements(%s) AS elem) END AS %s", jsonPath.String(), jsonExpr, quotedAlias), nil
		case fieldType == "dynamic":
			// PostgreSQL `->>` yields unquoted text for JSON strings, JSON text for
			// objects/arrays/numbers/booleans, and SQL NULL for JSON null or missing keys.
			return fmt.Sprintf("%s AS %s", textExpr, quotedAlias), nil
		case fieldType == "string":
			return fmt.Sprintf("%s AS %s", textExpr, quotedAlias), nil
		case fieldType == "int":
			return fmt.Sprintf("CASE WHEN jsonb_typeof(%s) = 'number' AND %s ~ '^-?[0-9]+$' THEN %s::bigint END AS %s", jsonPath.String(), textExpr, textExpr, quotedAlias), nil
		case fieldType == "float":
			return fmt.Sprintf("CASE WHEN jsonb_typeof(%s) = 'number' THEN %s::double precision END AS %s", jsonPath.String(), textExpr, quotedAlias), nil
		case fieldType == "bool":
			return fmt.Sprintf("CASE WHEN jsonb_typeof(%s) = 'boolean' THEN %s::boolean END AS %s", jsonPath.String(), textExpr, quotedAlias), nil
		default:
			return "", fmt.Errorf("lql schema bridge: unsupported raw field %q with field_type %q for target %q; project this field as a physical column (storage=\"projection\") instead", field.Name, field.FieldType, target)
		}
	default:
		jsonPath := "$." + escapeSQLStringLiteral(field.Name, target)
		var extractExpr string
		switch {
		case field.Structured || fieldType == "object":
			extractExpr = fmt.Sprintf("CASE WHEN json_type(json_extract(%s, '%s')) = 'OBJECT' THEN json_extract(%s, '%s') END", rawRef, jsonPath, rawRef, jsonPath)
		case isLQLArrayFieldType(fieldType):
			extractExpr = fmt.Sprintf("CASE WHEN json_type(json_extract(%s, '%s')) = 'ARRAY' THEN CAST(json_extract(%s, '%s') AS JSON[]) END", rawRef, jsonPath, rawRef, jsonPath)
		case fieldType == "dynamic":
			extractExpr = fmt.Sprintf("CASE WHEN json_type(json_extract(%s, '%s')) = 'VARCHAR' THEN json_extract_string(%s, '%s') WHEN json_type(json_extract(%s, '%s')) IS NOT NULL AND json_type(json_extract(%s, '%s')) != 'NULL' THEN CAST(json_extract(%s, '%s') AS VARCHAR) END", rawRef, jsonPath, rawRef, jsonPath, rawRef, jsonPath, rawRef, jsonPath, rawRef, jsonPath)
		case fieldType == "string":
			extractExpr = fmt.Sprintf("json_extract_string(%s, '%s')", rawRef, jsonPath)
		case fieldType == "int":
			extractExpr = fmt.Sprintf("TRY_CAST(json_extract_string(%s, '%s') AS BIGINT)", rawRef, jsonPath)
		case fieldType == "float":
			extractExpr = fmt.Sprintf("TRY_CAST(json_extract_string(%s, '%s') AS DOUBLE)", rawRef, jsonPath)
		case fieldType == "bool":
			extractExpr = fmt.Sprintf("TRY_CAST(json_extract_string(%s, '%s') AS BOOLEAN)", rawRef, jsonPath)
		default:
			return "", fmt.Errorf("lql schema bridge: unsupported raw field %q with field_type %q for target %q; project this field as a physical column (storage=\"projection\") instead", field.Name, field.FieldType, target)
		}
		return fmt.Sprintf("CASE WHEN json_valid(%s) THEN %s END AS %s", rawRef, extractExpr, quotedAlias), nil
	}
}

func collectReferencedLogicalFields(sql string, fields []LQLSchemaField, outputSchema []LQLColumn, clickhouseEscapes bool) map[string]bool {
	known := make(map[string]bool, len(fields))
	for _, field := range fields {
		known[field.Name] = true
	}
	needed := make(map[string]bool, len(fields))
	if len(findUnquotedTokenPositions(sql, "q.*", clickhouseEscapes)) > 0 {
		for _, field := range fields {
			needed[field.Name] = true
		}
		return needed
	}
	for _, col := range outputSchema {
		if known[col.Name] {
			needed[col.Name] = true
		}
	}
	for _, field := range fields {
		if needed[field.Name] {
			continue
		}
		if len(findUnquotedTokenPositions(sql, `q."`+field.Name+`"`, clickhouseEscapes)) > 0 ||
			len(findUnquotedTokenPositions(sql, "q.`"+field.Name+"`", clickhouseEscapes)) > 0 {
			needed[field.Name] = true
		}
	}
	return needed
}

// findUnquotedTokenPositions returns byte offsets of exact occurrences of token
// in sql that do not lie inside single-quoted SQL string literals.
func findUnquotedTokenPositions(sql string, token string, clickhouseEscapes bool) []int {
	if token == "" || len(sql) < len(token) {
		return nil
	}
	var positions []int
	inSingle := false
	for i := 0; i < len(sql); {
		if inSingle {
			if clickhouseEscapes && sql[i] == '\\' && i+1 < len(sql) {
				i += 2
				continue
			}
			if sql[i] == '\'' {
				if i+1 < len(sql) && sql[i+1] == '\'' {
					i += 2
					continue
				}
				inSingle = false
			}
			i++
			continue
		}
		if sql[i] == '\'' {
			inSingle = true
			i++
			continue
		}
		if strings.HasPrefix(sql[i:], token) {
			positions = append(positions, i)
			i += len(token)
			continue
		}
		i++
	}
	return positions
}

// rewriteLegacyDottedColumn rewrites unquoted occurrences of ident (such as
// q."error.stack") to col (q."error_stack") on unaliased legacy v0.5.1 plans.
// Bare SELECT list items without an existing AS alias receive `AS "error.stack"`
// so the canonical output column name is preserved regardless of column position.
func rewriteLegacyDottedColumn(sql string, ident string, col string, colName string) string {
	positions := findUnquotedTokenPositions(sql, ident, false)
	if len(positions) == 0 {
		return sql
	}
	var b strings.Builder
	b.Grow(len(sql) + len(positions)*(len(colName)+4))
	last := 0
	for _, pos := range positions {
		b.WriteString(sql[last:pos])
		after := strings.TrimLeft(sql[pos+len(ident):], " \t\r\n")
		alreadyAliased := len(after) >= 3 && strings.EqualFold(after[:2], "AS") && isSQLWhitespace(after[2])
		if !alreadyAliased && isBareSelectItemAt(sql, pos, pos+len(ident)) {
			b.WriteString(col)
			b.WriteString(" AS ")
			b.WriteString(colName)
		} else {
			b.WriteString(col)
		}
		last = pos + len(ident)
	}
	b.WriteString(sql[last:])
	return b.String()
}

func isSQLWhitespace(b byte) bool {
	return b == ' ' || b == '\t' || b == '\n' || b == '\r'
}

func isSQLWordChar(b byte) bool {
	return (b >= 'a' && b <= 'z') || (b >= 'A' && b <= 'Z') || (b >= '0' && b <= '9') || b == '_'
}

// isBareSelectItemAt reports whether sql[start:end] is a standalone item in a
// SELECT projection list (at the SELECT's own parenthesis depth, followed by
// ',' or FROM, and with SELECT as the nearest preceding clause keyword at that
// same parenthesis depth).
func isBareSelectItemAt(sql string, start int, end int) bool {
	after := strings.TrimLeft(sql[end:], " \t\r\n")
	if after != "" && after[0] != ',' {
		if len(after) < 4 || !strings.EqualFold(after[:4], "FROM") || (len(after) > 4 && isSQLWordChar(after[4])) {
			return false
		}
	}

	// Scan backwards from start, skipping any nested parenthesized expressions
	// and string literals, to find the nearest clause keyword at this paren depth.
	depth := 0
	inSingle := false
	for i := start - 1; i >= 0; i-- {
		ch := sql[i]
		if inSingle {
			if ch == '\'' {
				if i > 0 && sql[i-1] == '\'' {
					i--
					continue
				}
				inSingle = false
			}
			continue
		}
		switch ch {
		case '\'':
			inSingle = true
		case ')':
			depth++
		case '(':
			if depth == 0 {
				// Reached an enclosing '(' before seeing a clause keyword:
				// inside a function call or parenthesized expression, not a bare SELECT item.
				return false
			}
			depth--
		default:
			if depth != 0 || !isSQLWordChar(ch) {
				continue
			}
			wordEnd := i + 1
			for i > 0 && isSQLWordChar(sql[i-1]) {
				i--
			}
			word := strings.ToUpper(sql[i:wordEnd])
			switch word {
			case "SELECT":
				return true
			case "FROM", "WHERE", "GROUP", "ORDER", "HAVING", "LIMIT", "JOIN", "ON", "UNION":
				return false
			}
		}
	}
	return false
}

// normalizeCompiledParameterValue converts JSON-decoded whole numbers into
// int64 when the LQL compiler declares an integer or duration binding, so
// strict typed drivers (such as ClickHouse Int64 placeholders) bind natively.
func normalizeCompiledParameterValue(logicalType string, value any) any {
	switch strings.ToLower(strings.TrimSpace(logicalType)) {
	case "int", "duration":
		if num, ok := value.(float64); ok && !math.IsNaN(num) && !math.IsInf(num, 0) && math.Trunc(num) == num {
			return int64(num)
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

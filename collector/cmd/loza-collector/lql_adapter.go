package main

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	lru "github.com/hashicorp/golang-lru/v2"
)

const (
	maxLQLConcurrentRequests = 64
	defaultLQLPlanCacheSize  = 1024
	maxLQLUndrainedResponses = 32
)

type lqlStdioPool struct {
	workers  []*lqlStdioWorker
	idle     chan *lqlStdioWorker
	cache    *lru.Cache[string, ParameterizedPlan]
	protocol int
	compiler string
	language string
	closed   atomic.Bool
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
	Parameters      []lqlCanonicalParam `json:"p,omitempty"`
}

type lqlCanonicalParam struct {
	Name  string          `json:"n"`
	Type  string          `json:"t"`
	Value json.RawMessage `json:"v"`
}

type lqlStdioWorker struct {
	mu               sync.Mutex
	cmd              *exec.Cmd
	stdin            io.WriteCloser
	stdout           *bufio.Reader
	binary           string
	protocol         int
	compiler         string
	language         string
	timeout          time.Duration
	startupTimeout   time.Duration
	nextID           int64
	restartFailures  uint
	restartNotBefore time.Time
	lastRestartError error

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
			_ = w.Close(context.Background())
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
	}, nil
}

func (p *lqlStdioPool) Compile(ctx context.Context, req LQLCompileRequest) (ParameterizedPlan, error) {
	if req.Limit <= 0 || req.Limit > 1000 {
		req.Limit = 1000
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
	if p.closed.Load() {
		return ParameterizedPlan{}, NewLQLCompilerUnavailable(errors.New("lql compiler pool is closed"))
	}

	var worker *lqlStdioWorker
	select {
	case worker = <-p.idle:
	case <-ctx.Done():
		return ParameterizedPlan{}, ctx.Err()
	}
	defer func() {
		p.idle <- worker
	}()

	plan, err := worker.compile(ctx, source, req)
	if err != nil {
		return ParameterizedPlan{}, err
	}
	if cacheable && p.cache != nil {
		p.cache.Add(cacheKey, cloneParameterizedPlan(plan))
	}
	return plan, nil
}

func (p *lqlStdioPool) Close(ctx context.Context) error {
	p.closed.Store(true)
	var firstErr error
	for _, worker := range p.workers {
		if err := worker.Close(ctx); err != nil && firstErr == nil {
			firstErr = err
		}
	}
	return firstErr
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

func (c *lqlStdioWorker) start(ctx context.Context) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.startLocked(ctx)
}

func (c *lqlStdioWorker) startLocked(ctx context.Context) error {
	cmd := exec.Command(c.binary, "serve", "--stdio")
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
		return err
	}
	c.cmd, c.stdin, c.stdout = cmd, stdin, bufio.NewReader(stdout)
	c.startReaderLocked()
	response, err := c.requestLocked(ctx, "handshake", map[string]any{})
	if err != nil {
		_ = c.killLocked()
		return fmt.Errorf("lql handshake failed: %w", err)
	}
	var result struct {
		CompilerVersion string `json:"compiler_version"`
		LanguageVersion string `json:"language_version"`
		ProtocolVersion int    `json:"protocol_version"`
	}
	if err := json.Unmarshal(response.Result, &result); err != nil {
		_ = c.killLocked()
		return fmt.Errorf("invalid lql handshake: %w", err)
	}
	if result.ProtocolVersion != c.protocol || (c.compiler != "" && result.CompilerVersion != c.compiler) || result.LanguageVersion != c.language {
		_ = c.killLocked()
		return fmt.Errorf("lql version mismatch: protocol=%d compiler=%s language=%s", result.ProtocolVersion, result.CompilerVersion, result.LanguageVersion)
	}
	c.restartFailures = 0
	c.restartNotBefore = time.Time{}
	c.lastRestartError = nil
	return nil
}

func (c *lqlStdioWorker) compile(ctx context.Context, source string, req LQLCompileRequest) (ParameterizedPlan, error) {
	deadline := c.timeout
	if deadline <= 0 {
		deadline = 5 * time.Second
	}
	compileCtx, cancel := context.WithTimeout(ctx, deadline)
	defer cancel()
	c.mu.Lock()
	defer c.mu.Unlock()
	if err := c.ensureStartedLocked(compileCtx); err != nil {
		return ParameterizedPlan{}, NewLQLCompilerUnavailable(err)
	}
	response, err := c.requestLocked(compileCtx, "compile", map[string]any{
		"query":      source,
		"target":     req.Target,
		"parameters": req.Parameters,
		"schema":     nil,
		"policy": map[string]any{
			"allowed_sources": []string{"events"},
			"max_result_rows": req.Limit,
		},
		"scope": req.Scope,
	})
	if err != nil {
		if (errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded)) &&
			!c.isReaderDoneLocked() &&
			c.undrainedCount() <= maxLQLUndrainedResponses {
			return ParameterizedPlan{}, NewLQLCompilerUnavailable(err)
		}
		_ = c.killLocked()
		c.restartFailures = 0
		c.restartNotBefore = time.Time{}
		c.lastRestartError = err
		return ParameterizedPlan{}, NewLQLCompilerUnavailable(err)
	}
	if response.Error != nil {
		if len(response.Error.Diagnostics) > 0 {
			return ParameterizedPlan{}, &LQLCompileError{Diagnostics: response.Error.Diagnostics}
		}
		return ParameterizedPlan{}, NewLQLCompilerUnavailable(errors.New(response.Error.Message))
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
	if err := json.Unmarshal(response.Result, &body); err != nil {
		_ = c.killLocked()
		c.restartFailures = 0
		c.restartNotBefore = time.Time{}
		c.lastRestartError = err
		return ParameterizedPlan{}, NewLQLCompilerUnavailable(err)
	}
	for index := range body.Plan.OutputSchema {
		if body.Plan.OutputSchema[index].Type == "" {
			body.Plan.OutputSchema[index].Type = body.Plan.OutputSchema[index].FieldType
		}
	}
	args := make([]any, 0, len(body.Plan.Parameters))
	for _, parameter := range body.Plan.Parameters {
		args = append(args, parameter.Value)
	}
	return ParameterizedPlan{SQL: body.Plan.SQL, Args: args, OutputSchema: body.Plan.OutputSchema, Limit: req.Limit}, nil
}

func (c *lqlStdioWorker) Close(context.Context) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.killLocked()
}

func (c *lqlStdioWorker) killLocked() error {
	stdin, cmd := c.stdin, c.cmd
	c.cmd, c.stdin, c.stdout = nil, nil, nil
	if stdin != nil {
		_ = stdin.Close()
	}
	if cmd == nil {
		return nil
	}
	_ = cmd.Process.Kill()
	return cmd.Wait()
}

func (c *lqlStdioWorker) ensureStartedLocked(ctx context.Context) error {
	if c.cmd != nil && c.stdin != nil && c.stdout != nil {
		if !c.isReaderDoneLocked() {
			return nil
		}
		_ = c.killLocked()
	}
	if wait := time.Until(c.restartNotBefore); wait > 0 {
		return fmt.Errorf("lql compiler restart backoff active: %w", c.lastRestartError)
	}
	startCtx := ctx
	cancel := func() {}
	if c.startupTimeout > 0 {
		startCtx, cancel = context.WithTimeout(ctx, c.startupTimeout)
	}
	defer cancel()
	if err := c.startLocked(startCtx); err != nil {
		c.restartFailures++
		c.lastRestartError = err
		c.restartNotBefore = time.Now().Add(lqlRestartBackoff(c.restartFailures))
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

func (c *lqlStdioWorker) getReaderErr() error {
	c.pendingMu.Lock()
	err := c.readerErr
	c.pendingMu.Unlock()
	if err != nil {
		return err
	}
	return errors.New("lql stdio reader stopped")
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
// stdout for the lifetime of the current process. Callers must hold c.mu.
func (c *lqlStdioWorker) startReaderLocked() {
	done := make(chan struct{})
	c.readerDone = done
	c.pendingMu.Lock()
	c.outstanding = nil
	c.readerErr = nil
	c.pendingMu.Unlock()
	reader := c.stdout
	go c.readLoop(reader, done)
}

// readLoop continuously drains stdout and routes each response to the request
// waiting for it. It never stops on cancellation: a response for a request
// that has already returned simply has no pending channel and is discarded.
// Pipe EOF or malformed JSON stops the reader so the worker is killed and
// restarted cleanly.
func (c *lqlStdioWorker) readLoop(reader *bufio.Reader, done chan struct{}) {
	c.activeReaders.Add(1)
	defer c.activeReaders.Add(-1)
	defer close(done)
	for {
		line, err := reader.ReadBytes('\n')
		if err != nil {
			c.setReaderErr(err)
			// readerDone unblocks every waiter for this subprocess generation.
			return
		}
		var response lqlRPCResponse
		if err := json.Unmarshal(line, &response); err != nil {
			c.setReaderErr(fmt.Errorf("malformed lql response: %w", err))
			return
		}
		c.deliver(response)
	}
}

// deliver hands a response to the matching pending request. When the protocol
// variant omits the response id, responses are matched to request IDs in issue
// order; a cancelled request has no pending channel, so its late response is
// discarded instead of being misrouted to a later request.
func (c *lqlStdioWorker) deliver(response lqlRPCResponse) {
	c.pendingMu.Lock()
	defer c.pendingMu.Unlock()
	if response.ID != 0 {
		c.removeOutstanding(response.ID)
		if ch, ok := c.pending[response.ID]; ok {
			delete(c.pending, response.ID)
			ch <- lqlRPCResult{response: response}
		}
		return
	}
	if len(c.outstanding) == 0 {
		return
	}
	id := c.outstanding[0]
	c.outstanding = c.outstanding[1:]
	if ch, ok := c.pending[id]; ok {
		delete(c.pending, id)
		ch <- lqlRPCResult{response: response}
	}
}

// removeOutstanding drops an id from the issue-order queue. Called with
// pendingMu held.
func (c *lqlStdioWorker) removeOutstanding(id int64) {
	for index, queued := range c.outstanding {
		if queued == id {
			c.outstanding = append(c.outstanding[:index], c.outstanding[index+1:]...)
			return
		}
	}
}

func (c *lqlStdioWorker) requestLocked(ctx context.Context, method string, params any) (lqlRPCResponse, error) {
	if err := ctx.Err(); err != nil {
		return lqlRPCResponse{}, err
	}
	c.nextID++
	id := c.nextID
	request := map[string]any{"id": id, "method": method, "protocol_version": c.protocol, "language_version": c.language, "params": params}
	line, err := json.Marshal(request)
	if err != nil {
		return lqlRPCResponse{}, err
	}
	// Register the pending request before writing so the shared reader can
	// deliver a fast reply without racing this registration.
	resultCh := make(chan lqlRPCResult, 1)
	readerDone := c.readerDone
	c.pendingMu.Lock()
	if c.pending == nil {
		c.pending = make(map[int64]chan lqlRPCResult)
	}
	c.pending[id] = resultCh
	c.outstanding = append(c.outstanding, id)
	c.pendingMu.Unlock()
	defer func() {
		c.pendingMu.Lock()
		delete(c.pending, id)
		c.pendingMu.Unlock()
	}()

	if _, err := c.stdin.Write(append(line, '\n')); err != nil {
		return lqlRPCResponse{}, err
	}
	select {
	case <-ctx.Done():
		return lqlRPCResponse{}, ctx.Err()
	case <-readerDone:
		return lqlRPCResponse{}, c.getReaderErr()
	case res := <-resultCh:
		return res.response, res.err
	}
}

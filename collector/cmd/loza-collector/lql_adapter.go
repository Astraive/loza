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
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

type lqlStdioCompiler struct {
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
	schemaDoc        map[string]any
	sem              chan struct{}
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

func newLQLStdioCompiler(ctx context.Context, cfg collectorConfig) (*lqlStdioCompiler, error) {
	if strings.TrimSpace(cfg.lqlBinary) == "" {
		return nil, errors.New("lql compiler binary is empty; set lql.binary or set lql.enabled: false for local development")
	}
	if cfg.lqlMaxConcurrent > 1 {
		return nil, errors.New("lql stdio compiler supports exactly one concurrent request")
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
	maxConcurrent := 1
	compiler := &lqlStdioCompiler{
		binary: resolvedBinary, protocol: cfg.lqlExpectedProtocol,
		compiler: cfg.lqlExpectedCompiler, language: cfg.lqlExpectedLanguage,
		timeout: compileTimeout, startupTimeout: startup,
		schemaDoc: buildLQLSchemaDocument(cfg),
		sem:       make(chan struct{}, maxConcurrent),
	}
	if compiler.protocol == 0 {
		compiler.protocol = 1
	}
	if compiler.language == "" {
		compiler.language = "0.1"
	}
	startCtx, cancel := context.WithTimeout(ctx, startup)
	defer cancel()
	if err := compiler.start(startCtx); err != nil {
		return nil, err
	}
	return compiler, nil
}

func (c *lqlStdioCompiler) start(ctx context.Context) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.startLocked(ctx)
}

func (c *lqlStdioCompiler) startLocked(ctx context.Context) error {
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

func (c *lqlStdioCompiler) Compile(ctx context.Context, req LQLCompileRequest) (ParameterizedPlan, error) {
	select {
	case c.sem <- struct{}{}:
		defer func() { <-c.sem }()
	case <-ctx.Done():
		return ParameterizedPlan{}, ctx.Err()
	}
	if req.Limit <= 0 {
		req.Limit = 1000
	}
	if req.Limit > 1000 {
		req.Limit = 1000
	}
	source := strings.TrimSpace(req.Source)
	if source == "" {
		return ParameterizedPlan{}, NewLQLCompileError(LQLDiagnostic{Code: "LQL000", Severity: "error", Message: "query is empty"})
	}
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
		"schema":     c.schemaDoc,
		"policy": map[string]any{
			"allowed_sources": []string{"events"},
			"max_result_rows": req.Limit,
		},
		"scope": req.Scope,
	})
	if err != nil {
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
		args = append(args, coerceLQLBoundValue(parameter.LogicalType, parameter.Value))
	}
	return ParameterizedPlan{SQL: body.Plan.SQL, Args: args, OutputSchema: body.Plan.OutputSchema, Limit: req.Limit}, nil
}

func coerceLQLBoundValue(logicalType string, value any) any {
	if value == nil {
		return nil
	}
	switch strings.ToLower(strings.TrimSpace(logicalType)) {
	case "int", "integer", "duration":
		if num, ok := value.(float64); ok && num == math.Trunc(num) {
			return int64(num)
		}
	}
	return value
}

func (c *lqlStdioCompiler) Close(context.Context) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.killLocked()
}

func (c *lqlStdioCompiler) killLocked() error {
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

func (c *lqlStdioCompiler) ensureStartedLocked(ctx context.Context) error {
	if c.cmd != nil && c.stdin != nil && c.stdout != nil {
		return nil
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
func (c *lqlStdioCompiler) startReaderLocked() {
	done := make(chan struct{})
	c.readerDone = done
	c.pendingMu.Lock()
	c.outstanding = nil
	c.pendingMu.Unlock()
	reader := c.stdout
	go c.readLoop(reader, done)
}

// readLoop continuously drains stdout and routes each response to the request
// waiting for it. It never stops on cancellation: a response for a request
// that has already returned simply has no pending channel and is discarded.
func (c *lqlStdioCompiler) readLoop(reader *bufio.Reader, done chan struct{}) {
	c.activeReaders.Add(1)
	defer c.activeReaders.Add(-1)
	defer close(done)
	for {
		line, err := reader.ReadBytes('\n')
		if err != nil {
			// readerDone unblocks every waiter for this subprocess generation.
			return
		}
		var response lqlRPCResponse
		if err := json.Unmarshal(line, &response); err != nil {
			// Keep draining: a malformed line must not strand the stream.
			continue
		}
		c.deliver(response)
	}
}

// deliver hands a response to the matching pending request. When the protocol
// variant omits the response id, responses are matched to request IDs in issue
// order; a cancelled request has no pending channel, so its late response is
// discarded instead of being misrouted to a later request.
func (c *lqlStdioCompiler) deliver(response lqlRPCResponse) {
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
func (c *lqlStdioCompiler) removeOutstanding(id int64) {
	for index, queued := range c.outstanding {
		if queued == id {
			c.outstanding = append(c.outstanding[:index], c.outstanding[index+1:]...)
			return
		}
	}
}

func (c *lqlStdioCompiler) requestLocked(ctx context.Context, method string, params any) (lqlRPCResponse, error) {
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
		return lqlRPCResponse{}, errors.New("lql stdio reader stopped")
	case res := <-resultCh:
		return res.response, res.err
	}
}

type lqlCanonicalField struct {
	name       string
	fieldType  string
	nullable   bool
	structured bool
}

var canonicalLozaEventFields = []lqlCanonicalField{
	{name: "attrs", fieldType: "object", nullable: true, structured: true},
	{name: "checkpoints", fieldType: "array<dynamic>", nullable: true},
	{name: "collector", fieldType: "string", nullable: true},
	{name: "delivery_attempts", fieldType: "int", nullable: true},
	{name: "deployment", fieldType: "object", nullable: true, structured: true},
	{name: "deployment.environment", fieldType: "string", nullable: true},
	{name: "deployment.region", fieldType: "string", nullable: true},
	{name: "duration_ms", fieldType: "float", nullable: true},
	{name: "environment", fieldType: "string", nullable: true},
	{name: "error", fieldType: "object", nullable: true, structured: true},
	{name: "error.cause", fieldType: "string", nullable: true},
	{name: "error.code", fieldType: "string", nullable: true},
	{name: "error.message", fieldType: "string", nullable: true},
	{name: "error.retriable", fieldType: "bool", nullable: true},
	{name: "error.stack", fieldType: "string", nullable: true},
	{name: "error.type", fieldType: "string", nullable: true},
	{name: "errors", fieldType: "array<dynamic>", nullable: true},
	{name: "event", fieldType: "string", nullable: false},
	{name: "event_id", fieldType: "string", nullable: false},
	{name: "event_state", fieldType: "string", nullable: true},
	{name: "event_version", fieldType: "string", nullable: false},
	{name: "finished_at", fieldType: "string", nullable: true},
	{name: "groups", fieldType: "array<dynamic>", nullable: true},
	{name: "http", fieldType: "object", nullable: true, structured: true},
	{name: "http.client_ip", fieldType: "string", nullable: true},
	{name: "http.host", fieldType: "string", nullable: true},
	{name: "http.method", fieldType: "string", nullable: true},
	{name: "http.path", fieldType: "string", nullable: true},
	{name: "http.route", fieldType: "string", nullable: true},
	{name: "http.status_code", fieldType: "int", nullable: true},
	{name: "http.url", fieldType: "string", nullable: true},
	{name: "http.user_agent", fieldType: "string", nullable: true},
	{name: "incident_id", fieldType: "string", nullable: true},
	{name: "kind", fieldType: "string", nullable: false},
	{name: "level", fieldType: "string", nullable: true},
	{name: "links", fieldType: "array<dynamic>", nullable: true},
	{name: "message", fieldType: "string", nullable: true},
	{name: "method", fieldType: "string", nullable: true},
	{name: "organization", fieldType: "object", nullable: true, structured: true},
	{name: "organization.id", fieldType: "string", nullable: true},
	{name: "outcome", fieldType: "string", nullable: true},
	{name: "partial", fieldType: "bool", nullable: true},
	{name: "partial_reason", fieldType: "string", nullable: true},
	{name: "path", fieldType: "string", nullable: true},
	{name: "pii", fieldType: "object", nullable: true, structured: true},
	{name: "pii.classification", fieldType: "string", nullable: true},
	{name: "pii.redacted", fieldType: "bool", nullable: true},
	{name: "pii.redaction_policy", fieldType: "string", nullable: true},
	{name: "processes", fieldType: "array<dynamic>", nullable: true},
	{name: "redaction", fieldType: "object", nullable: true, structured: true},
	{name: "release", fieldType: "string", nullable: true},
	{name: "request_id", fieldType: "string", nullable: true},
	{name: "resource", fieldType: "object", nullable: true, structured: true},
	{name: "route", fieldType: "string", nullable: true},
	{name: "sampling", fieldType: "object", nullable: true, structured: true},
	{name: "schema_version", fieldType: "string", nullable: false},
	{name: "sdk", fieldType: "object", nullable: true, structured: true},
	{name: "sdk.language", fieldType: "string", nullable: true},
	{name: "sdk.name", fieldType: "string", nullable: true},
	{name: "sdk.version", fieldType: "string", nullable: true},
	{name: "service", fieldType: "string", nullable: false},
	{name: "source", fieldType: "object", nullable: true, structured: true},
	{name: "source.instance_id", fieldType: "string", nullable: true},
	{name: "source.sdk", fieldType: "dynamic", nullable: true},
	{name: "span_id", fieldType: "string", nullable: true},
	{name: "started_at", fieldType: "string", nullable: true},
	{name: "status_code", fieldType: "int", nullable: true},
	{name: "tenant", fieldType: "object", nullable: true, structured: true},
	{name: "tenant.id", fieldType: "string", nullable: true},
	{name: "timers", fieldType: "array<dynamic>", nullable: true},
	{name: "timestamp", fieldType: "timestamp", nullable: false},
	{name: "trace_flags", fieldType: "string", nullable: true},
	{name: "trace_id", fieldType: "string", nullable: true},
	{name: "user", fieldType: "object", nullable: true, structured: true},
	{name: "user.email", fieldType: "string", nullable: true},
	{name: "user.id", fieldType: "string", nullable: true},
	{name: "user.plan", fieldType: "string", nullable: true},
	{name: "version", fieldType: "string", nullable: true},
	{name: "workspace", fieldType: "object", nullable: true, structured: true},
	{name: "workspace.id", fieldType: "string", nullable: true},
}

func lqlFieldTypeFromSQL(sqlType, fallback string) string {
	upper := strings.ToUpper(strings.TrimSpace(sqlType))
	switch {
	case strings.Contains(upper, "TIMESTAMP") || strings.Contains(upper, "DATETIME"):
		return "timestamp"
	case strings.Contains(upper, "INT"):
		return "int"
	case strings.Contains(upper, "DOUBLE") || strings.Contains(upper, "FLOAT") || strings.Contains(upper, "REAL"):
		return "float"
	case strings.Contains(upper, "DECIMAL") || strings.Contains(upper, "NUMERIC"):
		return "decimal"
	case strings.Contains(upper, "BOOL"):
		return "bool"
	case upper != "":
		return "string"
	case fallback != "":
		return fallback
	default:
		return "string"
	}
}

// buildLQLSchemaDocument constructs a v1 LQL schema document from the
// collector's active DuckDB schema configuration, mapping projected columns
// (including timestamp, collector, and environment) to storage "projection"
// and unprojected canonical fields to storage "raw".
func buildLQLSchemaDocument(cfg collectorConfig) map[string]any {
	effective := withOwnershipProjections(cfg)
	table := strings.TrimSpace(effective.duckDBTable)
	if table == "" {
		table = "events"
	}
	rawColumn := strings.TrimSpace(effective.duckDBRawColumn)
	if rawColumn == "" {
		rawColumn = "raw"
	}
	storeRaw := effective.duckDBStoreRaw || strings.TrimSpace(cfg.duckDBRawColumn) != ""
	bareConfig := len(cfg.duckDBSchema) == 0 && !storeRaw

	fieldMap := make(map[string]map[string]any, len(canonicalLozaEventFields)+len(effective.duckDBSchema))
	canonicalTypes := make(map[string]string, len(canonicalLozaEventFields))
	for _, field := range canonicalLozaEventFields {
		canonicalTypes[field.name] = field.fieldType
		if storeRaw {
			fieldMap[field.name] = map[string]any{
				"name":        field.name,
				"field_type":  field.fieldType,
				"nullable":    field.nullable,
				"sensitivity": "public",
				"structured":  field.structured,
				"description": "",
				"physical": map[string]any{
					"source":  table,
					"column":  rawColumn,
					"storage": "raw",
				},
			}
		} else if bareConfig && !strings.Contains(field.name, ".") {
			fieldMap[field.name] = map[string]any{
				"name":        field.name,
				"field_type":  field.fieldType,
				"nullable":    field.nullable,
				"sensitivity": "public",
				"structured":  field.structured,
				"description": "",
				"physical": map[string]any{
					"source":  table,
					"column":  field.name,
					"storage": "projection",
				},
			}
		}
	}

	projectedCols := make([]string, 0, len(effective.duckDBSchema))
	for col := range effective.duckDBSchema {
		projectedCols = append(projectedCols, col)
	}
	sort.Strings(projectedCols)
	for _, physCol := range projectedCols {
		logicalPath := strings.TrimSpace(effective.duckDBSchema[physCol])
		physCol = strings.TrimSpace(physCol)
		if logicalPath == "" || physCol == "" {
			continue
		}
		fieldType := lqlFieldTypeFromSQL(effective.duckDBColumnTypes[logicalPath], canonicalTypes[logicalPath])
		nullable := true
		if existing, ok := fieldMap[logicalPath]; ok {
			if existingNullable, ok := existing["nullable"].(bool); ok {
				nullable = existingNullable
			}
		}
		fieldMap[logicalPath] = map[string]any{
			"name":        logicalPath,
			"field_type":  fieldType,
			"nullable":    nullable,
			"sensitivity": "public",
			"structured":  false,
			"description": "",
			"physical": map[string]any{
				"source":  table,
				"column":  physCol,
				"storage": "projection",
			},
		}
	}

	names := make([]string, 0, len(fieldMap))
	for name := range fieldMap {
		names = append(names, name)
	}
	sort.Strings(names)
	fields := make([]map[string]any, 0, len(names))
	for _, name := range names {
		fields = append(fields, fieldMap[name])
	}

	sourceDef := map[string]any{
		"physical": table,
		"fields":   fields,
	}
	if _, hasTimestamp := fieldMap["timestamp"]; hasTimestamp {
		sourceDef["ts_column"] = "timestamp"
	}
	return map[string]any{
		"schema_version": "v1",
		"sources": map[string]any{
			"events": sourceDef,
		},
	}
}

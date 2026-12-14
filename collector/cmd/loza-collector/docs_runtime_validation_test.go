package main

import (
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"regexp"
	"runtime"
	"sort"
	"strings"
	"testing"

	"github.com/astraive/loza/collector/internal/auth"
	collectorconfig "github.com/astraive/loza/collector/internal/config"
)

type docYAMLBlock struct {
	StartLine    int
	Content      string
	NonCollector string
}

var (
	docNonCollectorTagRe = regexp.MustCompile(`^<!--\s*non-collector-yaml:\s*([A-Za-z0-9_.-]+)\s*-->$`)
	docEnvPlaceholderRe  = regexp.MustCompile(`\$\{([A-Z][A-Z0-9_]*)\}`)
	docMetricNameRe      = regexp.MustCompile(`loza_collector_[a-z0-9_]+`)
	docExportAPIKeyRe    = regexp.MustCompile(`(?m)^\s*export\s+COLLECTOR_API_KEY="([^"]+)"`)
	docServerRouteRe     = regexp.MustCompile(`(?:dataRoute|globalRoute|registerDataRoute)\(\s*"(GET|POST|PUT|DELETE|PATCH)"\s*,\s*"(/[^"]+)"`)
	docPublicRouteRe     = regexp.MustCompile(`registerFunc\(\s*"(GET|POST|PUT|DELETE|PATCH)\s+(/[^"]+)"`)
)

func runtimeDocsRepoRoot(t *testing.T) string {
	t.Helper()
	_, testFile, _, ok := runtime.Caller(0)
	if !ok {
		t.Fatal("could not locate test source")
	}
	return filepath.Clean(filepath.Join(filepath.Dir(testFile), "..", "..", ".."))
}

func extractDocYAMLBlocks(t *testing.T, relPath, markdown string) []docYAMLBlock {
	t.Helper()
	document := strings.ReplaceAll(markdown, "\r\n", "\n")
	lines := strings.Split(document, "\n")

	var blocks []docYAMLBlock
	var current []string
	inYAML := false
	startLine := 0
	nonCollectorTag := ""
	lastNonEmptyLine := ""

	for i, line := range lines {
		trimmed := strings.TrimSpace(line)
		if !inYAML && trimmed == "```yaml" {
			inYAML = true
			startLine = i + 1
			current = nil
			nonCollectorTag = ""
			if m := docNonCollectorTagRe.FindStringSubmatch(lastNonEmptyLine); m != nil {
				nonCollectorTag = m[1]
			}
			continue
		}
		if inYAML && trimmed == "```" {
			blocks = append(blocks, docYAMLBlock{
				StartLine:    startLine,
				Content:      strings.Join(current, "\n"),
				NonCollector: nonCollectorTag,
			})
			inYAML = false
			current = nil
			lastNonEmptyLine = trimmed
			continue
		}
		if inYAML {
			current = append(current, line)
		} else if trimmed != "" {
			lastNonEmptyLine = trimmed
		}
	}
	if inYAML {
		t.Fatalf("%s:%d: unclosed yaml code block", relPath, startLine)
	}
	return blocks
}

func validateCollectorDocYAML(t *testing.T, yamlContent string, clearSecrets bool) error {
	t.Helper()

	fc, err := defaultFileConfig()
	if err != nil {
		return fmt.Errorf("load default config: %w", err)
	}
	if err := collectorconfig.Load([]byte(yamlContent), &fc); err != nil {
		return fmt.Errorf("strict config.Load: %w", err)
	}

	defaultSecretVars := []string{
		"COLLECTOR_AUTH_SERVER_SECRET",
		"COLLECTOR_INGEST_KEY_SECRET",
		"COLLECTOR_ADMIN_KEY_SECRET",
		"LOZA_STORAGE_ENCRYPTION_KEY",
	}

	if clearSecrets {
		for _, envVar := range defaultSecretVars {
			t.Setenv(envVar, "")
		}
	} else {
		for _, envVar := range defaultSecretVars {
			t.Setenv(envVar, "test-synthetic-secret-value")
		}
		for _, m := range docEnvPlaceholderRe.FindAllStringSubmatch(yamlContent, -1) {
			t.Setenv(m[1], "test-synthetic-secret-value")
		}
		for _, key := range fc.Auth.Keys {
			if name := strings.TrimSpace(key.SecretEnv); name != "" {
				t.Setenv(name, "test-synthetic-key-secret")
			}
		}
		for _, tok := range fc.Auth.Tokens {
			if name := strings.TrimSpace(tok.TokenEnv); name != "" {
				// Opaque bearer token (must not start with lz_).
				t.Setenv(name, "opaque-test-bearer-token-value")
			}
		}
		for _, grant := range fc.Auth.Grants {
			if name := strings.TrimSpace(grant.PasswordEnv); name != "" {
				t.Setenv(name, "test-synthetic-grant-password")
			}
			if name := strings.TrimSpace(grant.PublicIDEnv); name != "" {
				t.Setenv(name, "lz_pub_abcdefghijklmnopqrstuvwxyz0123456789")
			}
		}
		if encEnv := strings.TrimSpace(fc.Storage.EncryptionKeyEnv); encEnv != "" {
			t.Setenv(encEnv, "test-synthetic-storage-encryption-key")
		}
	}

	if err := applyEnvOverrides(&fc); err != nil {
		return fmt.Errorf("applyEnvOverrides: %w", err)
	}
	if err := validateFileConfig(fc); err != nil {
		return fmt.Errorf("validateFileConfig: %w", err)
	}
	return nil
}

func TestCollectorDocsYAMLBlocksValidateAgainstRuntime(t *testing.T) {
	repoRoot := runtimeDocsRepoRoot(t)
	docPaths := []string{
		"docs/configuration.md",
		"docs/collector-operations.md",
		"docs/deployment.md",
		"docs/security.md",
		"skills/loza-collector.md",
		"collector/docs/sink-reference.md",
	}

	for _, relPath := range docPaths {
		t.Run(relPath, func(t *testing.T) {
			raw, err := os.ReadFile(filepath.Join(repoRoot, relPath))
			if err != nil {
				t.Fatalf("read %s: %v", relPath, err)
			}
			blocks := extractDocYAMLBlocks(t, relPath, string(raw))
			validated := 0
			for _, block := range blocks {
				if block.NonCollector != "" {
					continue
				}
				if err := validateCollectorDocYAML(t, block.Content, false); err != nil {
					t.Errorf("%s:%d: YAML block failed runtime validation: %v\n---\n%s",
						relPath, block.StartLine, err, block.Content)
					continue
				}
				// Local-dev examples that disable auth and enable ephemeral keys must also
				// validate with all secret environment variables unset.
				if strings.Contains(block.Content, "allow_ephemeral_key: true") && strings.Contains(block.Content, "enabled: false") {
					if err := validateCollectorDocYAML(t, block.Content, true); err != nil {
						t.Errorf("%s:%d: local-dev YAML block failed runtime validation with empty secrets: %v\n---\n%s",
							relPath, block.StartLine, err, block.Content)
						continue
					}
				}
				validated++
			}
			if validated == 0 {
				t.Errorf("%s: expected at least one collector YAML block to validate", relPath)
			}
		})
	}

	t.Run("docs/configuration.md COLLECTOR_API_KEY examples parse cleanly", func(t *testing.T) {
		raw, err := os.ReadFile(filepath.Join(repoRoot, "docs", "configuration.md"))
		if err != nil {
			t.Fatalf("read docs/configuration.md: %v", err)
		}
		matches := docExportAPIKeyRe.FindAllStringSubmatch(string(raw), -1)
		if len(matches) == 0 {
			t.Fatal("docs/configuration.md: expected at least one COLLECTOR_API_KEY example")
		}
		for _, m := range matches {
			if _, err := auth.ParseKey(m[1]); err != nil {
				t.Errorf("docs/configuration.md: COLLECTOR_API_KEY example %q is invalid: %v", m[1], err)
			}
		}
	})

	t.Run("negative checks reject invalid collector YAML", func(t *testing.T) {
		invalidCases := map[string]string{
			"kafka_primary_storage": "storage:\n  primary: kafka\n",
			"primary_fanout_role":   "fanout:\n  outputs:\n    - name: bad\n      role: primary\n      type: duckdb\n      enabled: true\n      duckdb:\n        path: loza.db\n",
			"allow_privacy_mode":    "privacy:\n  mode: allow\n",
			"csv_export_format":     "duckdb:\n  export:\n    enabled: true\n    format: csv\n    interval: 1h\n    path: exports\n",
		}
		for name, badYAML := range invalidCases {
			t.Run(name, func(t *testing.T) {
				if err := validateCollectorDocYAML(t, badYAML, false); err == nil {
					t.Fatalf("expected invalid YAML %q to fail runtime validation", name)
				}
			})
		}
	})
}

func exportedMetricsFromHandler(t *testing.T) map[string]bool {
	t.Helper()
	state := &collectorState{}
	req := httptest.NewRequest(http.MethodGet, "/metrics", nil)
	rec := httptest.NewRecorder()
	state.metricsHandler().ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("GET /metrics returned status %d, want 200", rec.Code)
	}

	exported := make(map[string]bool)
	for _, line := range strings.Split(rec.Body.String(), "\n") {
		trimmed := strings.TrimSpace(line)
		if trimmed == "" {
			continue
		}
		if strings.HasPrefix(trimmed, "# TYPE ") {
			fields := strings.Fields(trimmed)
			if len(fields) >= 3 && strings.HasPrefix(fields[2], "loza_collector_") {
				exported[fields[2]] = true
			}
			continue
		}
		if strings.HasPrefix(trimmed, "#") {
			continue
		}
		fields := strings.Fields(trimmed)
		if len(fields) >= 2 {
			name := fields[0]
			if idx := strings.IndexByte(name, '{'); idx >= 0 {
				name = name[:idx]
			}
			if strings.HasPrefix(name, "loza_collector_") {
				exported[name] = true
			}
		}
	}
	if len(exported) == 0 {
		t.Fatal("metricsHandler() exported zero loza_collector_* metrics")
	}
	return exported
}

func findUnregisteredMetrics(content string, exported map[string]bool) []string {
	var missing []string
	seen := make(map[string]bool)
	for _, metric := range docMetricNameRe.FindAllString(content, -1) {
		if !exported[metric] && !seen[metric] {
			seen[metric] = true
			missing = append(missing, metric)
		}
	}
	sort.Strings(missing)
	return missing
}

func TestCollectorDocsMetricsMatchMetricsHandler(t *testing.T) {
	repoRoot := runtimeDocsRepoRoot(t)
	exported := exportedMetricsFromHandler(t)

	docPath := filepath.Join(repoRoot, "docs", "collector-operations.md")
	raw, err := os.ReadFile(docPath)
	if err != nil {
		t.Fatalf("read docs/collector-operations.md: %v", err)
	}
	content := string(raw)

	if missing := findUnregisteredMetrics(content, exported); len(missing) > 0 {
		t.Errorf("docs/collector-operations.md references metrics not exported by metricsHandler(): %v", missing)
	}

	documented := make(map[string]bool)
	for _, metric := range docMetricNameRe.FindAllString(content, -1) {
		documented[metric] = true
	}
	var undocumented []string
	for metric := range exported {
		if !documented[metric] {
			undocumented = append(undocumented, metric)
		}
	}
	sort.Strings(undocumented)
	if len(undocumented) > 0 {
		t.Errorf("metrics exported by metricsHandler() missing from docs/collector-operations.md: %v", undocumented)
	}

	t.Run("negative check detects unregistered metric", func(t *testing.T) {
		missing := findUnregisteredMetrics("rate(loza_collector_nonexistent_metric_total[5m])", exported)
		if len(missing) != 1 || missing[0] != "loza_collector_nonexistent_metric_total" {
			t.Fatalf("expected unregistered metric to be flagged, got %v", missing)
		}
	})
}

func extractCollectorCLIInvocations(markdown string) [][]string {
	document := strings.ReplaceAll(markdown, "\r\n", "\n")
	lines := strings.Split(document, "\n")

	var invocations [][]string
	inShell := false
	for _, line := range lines {
		trimmed := strings.TrimSpace(line)
		if !inShell && (trimmed == "```bash" || trimmed == "```sh" || trimmed == "```shell") {
			inShell = true
			continue
		}
		if inShell && trimmed == "```" {
			inShell = false
			continue
		}
		if !inShell || trimmed == "" || strings.HasPrefix(trimmed, "#") {
			continue
		}
		fields := strings.Fields(trimmed)
		if len(fields) == 0 {
			continue
		}
		var args []string
		switch {
		case strings.HasSuffix(fields[0], "loza-collector") || strings.HasSuffix(fields[0], "loza-collector.exe"):
			args = fields[1:]
		case len(fields) >= 3 && fields[0] == "go" && fields[1] == "run" && strings.HasSuffix(fields[2], "/cmd/loza-collector"):
			args = fields[3:]
		default:
			continue
		}
		invocations = append(invocations, args)
	}
	return invocations
}

func validateCollectorCLIFlags(t *testing.T, args []string) error {
	t.Helper()
	if len(args) > 0 {
		switch args[0] {
		case "run":
			args = args[1:]
		case "version", "-v", "--version":
			return nil
		case "config":
			if len(args) < 2 {
				return fmt.Errorf("config subcommand missing action")
			}
			_, err := loadPrintableConfig(args[2:])
			if err != nil && strings.Contains(err.Error(), "flag provided but not defined") {
				return err
			}
			return nil
		}
	}
	// Replace -c target with a nonexistent sentinel only to avoid reading relative doc paths,
	// while still running flag.FlagSet.Parse inside loadCollectorConfigFromArgs.
	sanitized := append([]string(nil), args...)
	for i := 0; i < len(sanitized)-1; i++ {
		if sanitized[i] == "-c" {
			sanitized[i+1] = filepath.Join(t.TempDir(), "nonexistent.yaml")
		}
	}
	_, err := loadCollectorConfigFromArgs(sanitized)
	if err != nil && strings.Contains(err.Error(), "flag provided but not defined") {
		return err
	}
	return nil
}

func TestCollectorDocsCLIFlagsMatchRuntime(t *testing.T) {
	repoRoot := runtimeDocsRepoRoot(t)
	docPaths := []string{
		"docs/getting-started.md",
		"docs/deployment.md",
		"collector/docs/getting-started.md",
	}

	checked := 0
	for _, relPath := range docPaths {
		raw, err := os.ReadFile(filepath.Join(repoRoot, relPath))
		if err != nil {
			t.Fatalf("read %s: %v", relPath, err)
		}
		invocations := extractCollectorCLIInvocations(string(raw))
		if len(invocations) == 0 {
			t.Errorf("%s: expected at least one loza-collector CLI invocation", relPath)
			continue
		}
		for _, args := range invocations {
			checked++
			if err := validateCollectorCLIFlags(t, args); err != nil {
				t.Errorf("%s: CLI invocation %q failed flag validation: %v", relPath, strings.Join(args, " "), err)
			}
		}
	}
	if checked == 0 {
		t.Fatal("expected at least one documented loza-collector CLI invocation")
	}

	t.Run("negative check rejects undefined --config flag", func(t *testing.T) {
		if err := validateCollectorCLIFlags(t, []string{"--config", "configs/loza.local.yaml"}); err == nil {
			t.Fatal("expected undefined --config flag to fail validation")
		}
	})
}

func TestCollectorDocsRoutesMatchHTTPServer(t *testing.T) {
	repoRoot := runtimeDocsRepoRoot(t)

	serverRaw, err := os.ReadFile(filepath.Join(repoRoot, "collector", "server", "http", "server.go"))
	if err != nil {
		t.Fatalf("read collector/server/http/server.go: %v", err)
	}
	serverSrc := string(serverRaw)

	routes := make(map[string]bool)
	for _, m := range docServerRouteRe.FindAllStringSubmatch(serverSrc, -1) {
		routes[m[1]+" "+m[2]] = true
	}
	for _, m := range docPublicRouteRe.FindAllStringSubmatch(serverSrc, -1) {
		routes[m[1]+" "+m[2]] = true
	}
	routes["GET /metrics"] = true

	if len(routes) == 0 {
		t.Fatal("failed to extract any HTTP routes from collector/server/http/server.go")
	}

	skillRaw, err := os.ReadFile(filepath.Join(repoRoot, "skills", "loza-collector.md"))
	if err != nil {
		t.Fatalf("read skills/loza-collector.md: %v", err)
	}
	skillDoc := string(skillRaw)

	var routeList []string
	for route := range routes {
		routeList = append(routeList, route)
	}
	sort.Strings(routeList)

	for _, route := range routeList {
		parts := strings.SplitN(route, " ", 2)
		path := parts[1]
		if !strings.Contains(skillDoc, path) {
			t.Errorf("skills/loza-collector.md: missing registered HTTP route %q", route)
		}
	}

	authRaw, err := os.ReadFile(filepath.Join(repoRoot, "docs", "authorization.md"))
	if err != nil {
		t.Fatalf("read docs/authorization.md: %v", err)
	}
	authDoc := string(authRaw)
	requiredAuthRoutes := []string{
		"/validate",
		"/schema/fields",
		"/database/connections",
		"/database/connections/{name}/test",
		"/database/query",
	}
	for _, routePath := range requiredAuthRoutes {
		if !strings.Contains(authDoc, routePath) {
			t.Errorf("docs/authorization.md: missing documented route %q", routePath)
		}
	}
}

package config

import (
	"os"
	"path/filepath"
	"regexp"
	"runtime"
	"strings"
	"testing"
)

type markdownYAMLBlock struct {
	StartLine    int
	Content      string
	NonCollector string
}

func collectorDocsRepoRoot(t *testing.T) string {
	t.Helper()
	_, testFile, _, ok := runtime.Caller(0)
	if !ok {
		t.Fatal("could not locate test source")
	}
	return filepath.Clean(filepath.Join(filepath.Dir(testFile), "..", "..", ".."))
}

var nonCollectorYAMLTagRe = regexp.MustCompile(`^<!--\s*non-collector-yaml:\s*([A-Za-z0-9_.-]+)\s*-->$`)

func extractMarkdownYAMLBlocks(t *testing.T, relPath, markdown string) []markdownYAMLBlock {
	t.Helper()
	document := strings.ReplaceAll(markdown, "\r\n", "\n")
	lines := strings.Split(document, "\n")

	var blocks []markdownYAMLBlock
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
			if m := nonCollectorYAMLTagRe.FindStringSubmatch(lastNonEmptyLine); m != nil {
				nonCollectorTag = m[1]
			}
			continue
		}
		if inYAML && trimmed == "```" {
			blocks = append(blocks, markdownYAMLBlock{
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

func TestCollectorDocsYAMLBlocksLoadStrictly(t *testing.T) {
	repoRoot := collectorDocsRepoRoot(t)
	docPaths := []string{
		"docs/configuration.md",
		"docs/collector-operations.md",
		"docs/deployment.md",
		"docs/migration-guide.md",
		"docs/otlp-ingestion.md",
		"skills/loza-collector.md",
		"collector/docs/sink-reference.md",
	}

	for _, relPath := range docPaths {
		relPath := relPath
		t.Run(relPath, func(t *testing.T) {
			raw, err := os.ReadFile(filepath.Join(repoRoot, relPath))
			if err != nil {
				t.Fatalf("read %s: %v", relPath, err)
			}
			blocks := extractMarkdownYAMLBlocks(t, relPath, string(raw))
			validated := 0
			for _, block := range blocks {
				if block.NonCollector != "" {
					continue
				}
				var cfg Config
				if err := Load([]byte(block.Content), &cfg); err != nil {
					t.Errorf("%s:%d: collector YAML block failed strict config.Load: %v\n---\n%s",
						relPath, block.StartLine, err, block.Content)
					continue
				}
				validated++
			}
			if validated == 0 {
				t.Errorf("%s: expected at least one collector YAML block to validate", relPath)
			}
		})
	}
}

func runtimeCollectorEnvVars(t *testing.T, repoRoot string) map[string]bool {
	t.Helper()
	vars := make(map[string]bool)

	configGo, err := os.ReadFile(filepath.Join(repoRoot, "collector", "cmd", "loza-collector", "config.go"))
	if err != nil {
		t.Fatalf("read collector config.go: %v", err)
	}
	envCallRe := regexp.MustCompile(`(?:setString|setStringLower|setInt|setInt64|setFloat64|setBool|setDuration|setCSV|get)\("([A-Z0-9_]+)"`)
	for _, m := range envCallRe.FindAllStringSubmatch(string(configGo), -1) {
		vars[m[1]] = true
	}
	aliasCallRe := regexp.MustCompile(`resolveEnvWithAlias\("([A-Z0-9_]+)",\s*"([A-Z0-9_]+)"`)
	for _, m := range aliasCallRe.FindAllStringSubmatch(string(configGo), -1) {
		vars[m[1]] = true
		vars[m[2]] = true
	}

	schemaGo, err := os.ReadFile(filepath.Join(repoRoot, "collector", "internal", "config", "schema.go"))
	if err != nil {
		t.Fatalf("read collector schema.go: %v", err)
	}
	defaultsVarRe := regexp.MustCompile(`defaultsEnvVar\s*=\s*"([A-Z0-9_]+)"`)
	for _, m := range defaultsVarRe.FindAllStringSubmatch(string(schemaGo), -1) {
		vars[m[1]] = true
	}

	entrypoint, err := os.ReadFile(filepath.Join(repoRoot, "collector", "deploy", "docker", "docker-entrypoint.sh"))
	if err != nil {
		t.Fatalf("read docker-entrypoint.sh: %v", err)
	}
	shVarRe := regexp.MustCompile(`\$([A-Z][A-Z0-9_]+)`)
	for _, m := range shVarRe.FindAllStringSubmatch(string(entrypoint), -1) {
		vars[m[1]] = true
	}

	if len(vars) == 0 {
		t.Fatal("failed to extract any runtime collector environment variables")
	}
	return vars
}

func extractMarkdownSection(markdown, heading string) string {
	document := strings.ReplaceAll(markdown, "\r\n", "\n")
	lines := strings.Split(document, "\n")
	inSection := false
	var out []string
	for _, line := range lines {
		if strings.TrimSpace(line) == heading {
			inSection = true
			continue
		}
		if inSection && strings.HasPrefix(line, "## ") {
			break
		}
		if inSection {
			out = append(out, line)
		}
	}
	return strings.Join(out, "\n")
}

func TestCollectorDocsEnvVarsMatchRuntime(t *testing.T) {
	repoRoot := collectorDocsRepoRoot(t)
	runtimeVars := runtimeCollectorEnvVars(t, repoRoot)

	// 1. Validate exported env vars in docs/configuration.md ## Environment Variables.
	cfgDocRaw, err := os.ReadFile(filepath.Join(repoRoot, "docs", "configuration.md"))
	if err != nil {
		t.Fatalf("read docs/configuration.md: %v", err)
	}
	cfgDoc := string(cfgDocRaw)
	envSection := extractMarkdownSection(cfgDoc, "## Environment Variables")
	if envSection == "" {
		t.Fatal("docs/configuration.md: missing '## Environment Variables' section")
	}
	exportRe := regexp.MustCompile(`(?m)^\s*export\s+([A-Z][A-Z0-9_]+)=`)
	exportedMatches := exportRe.FindAllStringSubmatch(envSection, -1)
	if len(exportedMatches) == 0 {
		t.Fatal("docs/configuration.md: expected at least one exported env var in '## Environment Variables'")
	}
	for _, m := range exportedMatches {
		if !runtimeVars[m[1]] {
			t.Errorf("docs/configuration.md: documented collector env var %q is not read by collector runtime", m[1])
		}
	}

	// 2. Validate collector env vars in docs/ports.md (table rows and Docker -e flags).
	portsDocRaw, err := os.ReadFile(filepath.Join(repoRoot, "docs", "ports.md"))
	if err != nil {
		t.Fatalf("read docs/ports.md: %v", err)
	}
	portsDoc := string(portsDocRaw)
	backtickEnvRe := regexp.MustCompile("`([A-Z][A-Z0-9_]+)`")
	for idx, line := range strings.Split(strings.ReplaceAll(portsDoc, "\r\n", "\n"), "\n") {
		if strings.HasPrefix(line, "|") && strings.Contains(line, "Collector") {
			for _, m := range backtickEnvRe.FindAllStringSubmatch(line, -1) {
				if !runtimeVars[m[1]] {
					t.Errorf("docs/ports.md:%d: collector table env var %q is not read by collector runtime", idx+1, m[1])
				}
			}
		}
	}
	dockerEnvRe := regexp.MustCompile(`-e\s+([A-Z][A-Z0-9_]+)=`)
	for _, m := range dockerEnvRe.FindAllStringSubmatch(portsDoc, -1) {
		if !runtimeVars[m[1]] {
			t.Errorf("docs/ports.md: Docker example env var %q is not read by collector runtime or entrypoint", m[1])
		}
	}

	// 3. Ensure none of the previously documented unread collector env vars reappear.
	forbiddenVars := []string{
		"LOZA_COLLECTOR_ADDR",
		"LOZA_DUCKDB_PATH",
		"LOZA_RETENTION_DAYS",
		"LOZA_RETENTION_MAX_SIZE",
		"LOZA_LOGGING_LEVEL",
		"LOZA_RELIABILITY_MODE",
		"COLLECTOR_SERVER_PORT",
		"COLLECTOR_GRAPHQL_PORT",
		"COLLECTOR_METRICS_PORT",
		"LOZA_COLLECTOR_CONFIG",
	}
	for _, doc := range []struct {
		path    string
		content string
	}{
		{"docs/configuration.md", cfgDoc},
		{"docs/ports.md", portsDoc},
	} {
		for _, bad := range forbiddenVars {
			if strings.Contains(doc.content, bad) {
				t.Errorf("%s: contains unread collector env var %q", doc.path, bad)
			}
		}
	}
}

func TestCollectorDocsMetricsMatchRuntime(t *testing.T) {
	repoRoot := collectorDocsRepoRoot(t)

	namesRaw, err := os.ReadFile(filepath.Join(repoRoot, "collector", "internal", "metrics", "names.go"))
	if err != nil {
		t.Fatalf("read metrics/names.go: %v", err)
	}
	canonicalMetrics := make(map[string]bool)
	metricDefRe := regexp.MustCompile(`"(loza_collector_[a-z0-9_]+)"`)
	for _, m := range metricDefRe.FindAllStringSubmatch(string(namesRaw), -1) {
		canonicalMetrics[m[1]] = true
	}
	if len(canonicalMetrics) == 0 {
		t.Fatal("failed to parse any canonical metrics from collector/internal/metrics/names.go")
	}

	docPaths := []string{
		"docs/collector-operations.md",
		"docs/architecture.md",
		"docs/deployment.md",
		"docs/configuration.md",
		"skills/loza-collector.md",
		"collector/docs/sink-reference.md",
	}
	metricRefRe := regexp.MustCompile(`loza_collector_[a-z0-9_]+`)
	for _, relPath := range docPaths {
		raw, err := os.ReadFile(filepath.Join(repoRoot, relPath))
		if err != nil {
			t.Fatalf("read %s: %v", relPath, err)
		}
		for i, line := range strings.Split(strings.ReplaceAll(string(raw), "\r\n", "\n"), "\n") {
			for _, metric := range metricRefRe.FindAllString(line, -1) {
				if !canonicalMetrics[metric] {
					t.Errorf("%s:%d: metric %q is not defined in collector/internal/metrics/names.go", relPath, i+1, metric)
				}
			}
		}
	}
}

func TestCollectorDocsReferencedPathsExist(t *testing.T) {
	repoRoot := collectorDocsRepoRoot(t)

	// Explicitly verify key documented assets.
	requiredPaths := []string{
		"collector/deploy/observability/grafana/provisioning/dashboards/loza-collector.json",
		"collector/deploy/observability/prometheus.yml",
		"collector/loza-collector.defaults.yaml",
		"collector/cmd/loza-collector/config.go",
		"collector/deploy/docker-compose.yml",
	}
	for _, relPath := range requiredPaths {
		if _, err := os.Stat(filepath.Join(repoRoot, relPath)); err != nil {
			t.Errorf("required documented asset %s does not exist: %v", relPath, err)
		}
	}

	// Dynamically verify backticked collector/* file paths in collector docs.
	docPaths := []string{
		"docs/collector-operations.md",
		"docs/configuration.md",
		"docs/ports.md",
		"docs/deployment.md",
		"skills/loza-collector.md",
	}
	repoFilePathRe := regexp.MustCompile("`(collector/(?:deploy|configs|cmd|internal|docs)/[A-Za-z0-9_./-]+\\.[A-Za-z0-9]+|collector/loza-collector\\.defaults\\.yaml)`")
	for _, relPath := range docPaths {
		raw, err := os.ReadFile(filepath.Join(repoRoot, relPath))
		if err != nil {
			t.Fatalf("read %s: %v", relPath, err)
		}
		for i, line := range strings.Split(strings.ReplaceAll(string(raw), "\r\n", "\n"), "\n") {
			for _, m := range repoFilePathRe.FindAllStringSubmatch(line, -1) {
				ref := m[1]
				if _, err := os.Stat(filepath.Join(repoRoot, ref)); err != nil {
					t.Errorf("%s:%d: referenced repository path %q does not exist", relPath, i+1, ref)
				}
			}
		}
	}
}

func TestCollectorDocsNoStaleRoutesPortsOrKeys(t *testing.T) {
	repoRoot := collectorDocsRepoRoot(t)
	docPaths := []string{
		"docs/configuration.md",
		"docs/ports.md",
		"docs/collector-operations.md",
		"docs/deployment.md",
		"docs/architecture.md",
		"docs/getting-started.md",
		"examples/collector-docker/README.md",
		"skills/loza-collector.md",
		"collector/docs/sink-reference.md",
		"collector/docs/architecture.md",
	}
	forbiddenSnippets := []string{
		"/core/status",
		"/core/dlq/",
		"/core/query",
		"GET /events",
		"curl http://localhost:9308/events?",
		"9311",
		"loza_collector_request_duration_seconds_bucket",
		"grafana-dashboard.json",
		"storage.duckdb.retention_days",
	}

	for _, relPath := range docPaths {
		raw, err := os.ReadFile(filepath.Join(repoRoot, relPath))
		if err != nil {
			t.Fatalf("read %s: %v", relPath, err)
		}
		for i, line := range strings.Split(strings.ReplaceAll(string(raw), "\r\n", "\n"), "\n") {
			for _, bad := range forbiddenSnippets {
				if strings.Contains(line, bad) {
					t.Errorf("%s:%d: contains stale reference %q", relPath, i+1, bad)
				}
			}
		}
	}
}

func TestCollectorDocsMigrationGuideNoInvalidReferences(t *testing.T) {
	repoRoot := collectorDocsRepoRoot(t)
	relPath := "docs/migration-guide.md"
	raw, err := os.ReadFile(filepath.Join(repoRoot, relPath))
	if err != nil {
		t.Fatalf("read %s: %v", relPath, err)
	}
	content := string(raw)

	forbidden := []struct {
		label string
		re    *regexp.Regexp
	}{
		{label: "loza import", re: regexp.MustCompile(`(?i)\bloza\s+import\b`)},
		{label: "event_type", re: regexp.MustCompile(`\bevent_type\b`)},
		{label: "service_name", re: regexp.MustCompile(`\bservice_name\b`)},
		{label: "delivery_policy", re: regexp.MustCompile(`\bdelivery_policy\b`)},
		{label: "datadog", re: regexp.MustCompile(`(?i)\bdatadog\b`)},
	}
	for i, line := range strings.Split(strings.ReplaceAll(content, "\r\n", "\n"), "\n") {
		for _, bad := range forbidden {
			if bad.re.MatchString(line) {
				t.Errorf("%s:%d: contains forbidden migration-guide reference %q", relPath, i+1, bad.label)
			}
		}
	}

	blocks := extractMarkdownYAMLBlocks(t, relPath, content)
	if len(blocks) == 0 {
		t.Fatalf("%s: expected at least one YAML block", relPath)
	}
	for _, block := range blocks {
		var cfg Config
		if err := Load([]byte(block.Content), &cfg); err != nil {
			t.Errorf("%s:%d: migration guide YAML block failed strict config.Load: %v\n---\n%s",
				relPath, block.StartLine, err, block.Content)
		}
	}
}

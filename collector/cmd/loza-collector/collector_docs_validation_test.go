package main

import (
	"bytes"
	"encoding/json"
	"os"
	"path/filepath"
	"regexp"
	"runtime"
	"strings"
	"testing"

	collectorconfig "github.com/astraive/loza/collector/internal/config"
	"github.com/astraive/loza/collector/internal/ingest"
)

type docCodeBlock struct {
	StartLine    int
	Section      string
	Subsection   string
	Content      string
	NonCollector string
}

var docNonCollectorYAMLTagRe = regexp.MustCompile(`^<!--\s*non-collector-yaml:\s*([A-Za-z0-9_.-]+)\s*-->$`)

func collectorCmdDocsRepoRoot(t *testing.T) string {
	t.Helper()
	_, testFile, _, ok := runtime.Caller(0)
	if !ok {
		t.Fatal("could not locate test source")
	}
	return filepath.Clean(filepath.Join(filepath.Dir(testFile), "..", "..", ".."))
}

func extractDocCodeBlocks(t *testing.T, relPath, markdown, lang string) []docCodeBlock {
	t.Helper()
	document := strings.ReplaceAll(markdown, "\r\n", "\n")
	lines := strings.Split(document, "\n")

	var blocks []docCodeBlock
	var current []string
	inBlock := false
	startLine := 0
	nonCollectorTag := ""
	lastNonEmptyLine := ""
	section := ""
	subsection := ""
	openFence := "```" + lang

	for i, line := range lines {
		trimmed := strings.TrimSpace(line)
		if !inBlock {
			switch {
			case strings.HasPrefix(trimmed, "## "):
				section = trimmed
				subsection = ""
			case strings.HasPrefix(trimmed, "### "):
				subsection = trimmed
			}
			if trimmed == openFence {
				inBlock = true
				startLine = i + 1
				current = nil
				nonCollectorTag = ""
				if m := docNonCollectorYAMLTagRe.FindStringSubmatch(lastNonEmptyLine); m != nil {
					nonCollectorTag = m[1]
				}
				continue
			}
			if trimmed != "" {
				lastNonEmptyLine = trimmed
			}
			continue
		}

		if trimmed == "```" {
			blocks = append(blocks, docCodeBlock{
				StartLine:    startLine,
				Section:      section,
				Subsection:   subsection,
				Content:      strings.Join(current, "\n"),
				NonCollector: nonCollectorTag,
			})
			inBlock = false
			current = nil
			lastNonEmptyLine = trimmed
			continue
		}
		current = append(current, line)
	}
	if inBlock {
		t.Fatalf("%s:%d: unclosed %s code block", relPath, startLine, lang)
	}
	return blocks
}

func clearAmbientCollectorSecrets(t *testing.T) {
	t.Helper()
	for _, envVar := range []string{
		"COLLECTOR_AUTH_SERVER_SECRET",
		"COLLECTOR_SERVER_SECRET",
		"COLLECTOR_INGEST_KEY_SECRET",
		"COLLECTOR_ADMIN_KEY_SECRET",
		"LOZA_STORAGE_ENCRYPTION_KEY",
	} {
		t.Setenv(envVar, "")
	}
}

func injectReferencedSecrets(t *testing.T, fc *fileConfig, isPartialFragment bool) {
	t.Helper()

	if raw := strings.TrimSpace(fc.Auth.ServerSecret); strings.HasPrefix(raw, "${") && strings.HasSuffix(raw, "}") && len(raw) > 3 {
		t.Setenv(raw[2:len(raw)-1], "synthetic-test-server-secret")
	}
	for _, key := range fc.Auth.Keys {
		if envName := strings.TrimSpace(key.SecretEnv); envName != "" {
			t.Setenv(envName, "synthetic-test-key-secret")
		}
	}
	for _, token := range fc.Auth.Tokens {
		if envName := strings.TrimSpace(token.TokenEnv); envName != "" {
			t.Setenv(envName, "synthetic-opaque-test-token")
		}
	}
	for _, grant := range fc.Auth.Grants {
		if envName := strings.TrimSpace(grant.PasswordEnv); envName != "" {
			t.Setenv(envName, "synthetic-grant-password")
		}
	}

	if !fc.Storage.AllowEphemeralKey && !fc.Storage.AllowUnencrypted && strings.TrimSpace(fc.Storage.EncryptionKey) == "" {
		envName := strings.TrimSpace(fc.Storage.EncryptionKeyEnv)
		if envName == "" {
			envName = "LOZA_STORAGE_ENCRYPTION_KEY"
		}
		t.Setenv(envName, "synthetic-storage-encryption-key")
	}

	// Partial auth.tokens / auth.keys reference fragments may specify a collector
	// slug that was declared in a preceding snippet rather than repeated inline.
	if isPartialFragment && len(fc.Auth.Collectors) == 0 {
		seen := make(map[string]struct{})
		addCollector := func(slug string) {
			slug = strings.TrimSpace(slug)
			if slug == "" {
				return
			}
			if _, ok := seen[slug]; ok {
				return
			}
			seen[slug] = struct{}{}
			fc.Auth.Collectors = append(fc.Auth.Collectors, collectorconfig.AuthCollectorConfig{Slug: slug})
		}
		for _, key := range fc.Auth.Keys {
			addCollector(key.Collector)
		}
		for _, token := range fc.Auth.Tokens {
			addCollector(token.Collector)
		}
	}
}

func validateCollectorDocYAMLBlock(t *testing.T, relPath string, block docCodeBlock) error {
	t.Helper()
	clearAmbientCollectorSecrets(t)

	fc, err := defaultFileConfig()
	if err != nil {
		return err
	}
	if err := collectorconfig.Load([]byte(block.Content), &fc); err != nil {
		return err
	}

	isFullLocalDev := relPath == "docs/configuration.md" &&
		block.Section == "## Configuration Examples" &&
		block.Subsection == "### Development (Local)"
	isPartialFragment := !(relPath == "docs/configuration.md" && block.Section == "## Configuration Examples")

	if !isFullLocalDev {
		injectReferencedSecrets(t, &fc, isPartialFragment)
	}
	if err := applyEnvOverrides(&fc); err != nil {
		return err
	}
	return validateFileConfig(fc)
}

func TestCollectorDocsYAMLBlocksPassSemanticValidation(t *testing.T) {
	repoRoot := collectorCmdDocsRepoRoot(t)
	docPaths := []string{
		"docs/configuration.md",
		"docs/collector-operations.md",
		"docs/deployment.md",
	}

	for _, relPath := range docPaths {
		relPath := relPath
		t.Run(relPath, func(t *testing.T) {
			raw, err := os.ReadFile(filepath.Join(repoRoot, relPath))
			if err != nil {
				t.Fatalf("read %s: %v", relPath, err)
			}
			blocks := extractDocCodeBlocks(t, relPath, string(raw), "yaml")
			validated := 0
			for _, block := range blocks {
				if block.NonCollector != "" {
					continue
				}
				if err := validateCollectorDocYAMLBlock(t, relPath, block); err != nil {
					t.Errorf("%s:%d (%s / %s): collector YAML block failed semantic validation: %v\n---\n%s",
						relPath, block.StartLine, block.Section, block.Subsection, err, block.Content)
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

func TestCollectorDocsGettingStartedIngestResponseMatchesSchema(t *testing.T) {
	repoRoot := collectorCmdDocsRepoRoot(t)
	relPath := "collector/docs/getting-started.md"
	raw, err := os.ReadFile(filepath.Join(repoRoot, relPath))
	if err != nil {
		t.Fatalf("read %s: %v", relPath, err)
	}
	blocks := extractDocCodeBlocks(t, relPath, string(raw), "json")
	if len(blocks) == 0 {
		t.Fatalf("%s: expected at least one json response block", relPath)
	}

	for _, block := range blocks {
		dec := json.NewDecoder(bytes.NewReader([]byte(block.Content)))
		dec.DisallowUnknownFields()
		var resp ingest.Response
		if err := dec.Decode(&resp); err != nil {
			t.Errorf("%s:%d: ingest response JSON does not match ingest.Response: %v\n%s",
				relPath, block.StartLine, err, block.Content)
			continue
		}
		if resp.Status != ingest.StatusAccepted || resp.Accepted != 1 {
			t.Errorf("%s:%d: expected accepted response with accepted=1, got %+v",
				relPath, block.StartLine, resp)
		}
	}
}

func TestCollectorDocsSemanticValidationRejectsDrift(t *testing.T) {
	cases := []struct {
		name    string
		relPath string
		block   docCodeBlock
		wantErr string
	}{
		{
			name:    "rejects storage.primary kafka",
			relPath: "docs/configuration.md",
			block: docCodeBlock{
				Section:    "## Configuration Examples",
				Subsection: "### Kafka Queue Mode",
				Content:    "storage:\n  primary: kafka\n",
			},
			wantErr: "storage.primary must be duckdb, postgres, or clickhouse",
		},
		{
			name:    "rejects privacy.mode allow",
			relPath: "docs/configuration.md",
			block: docCodeBlock{
				Section:    "## Collector Configuration",
				Subsection: "### `privacy`",
				Content:    "privacy:\n  mode: allow\n",
			},
			wantErr: "privacy.mode must be off, warn, or enforce",
		},
		{
			name:    "rejects unencrypted local dev example without opt-out",
			relPath: "docs/configuration.md",
			block: docCodeBlock{
				Section:    "## Configuration Examples",
				Subsection: "### Development (Local)",
				Content: strings.Join([]string{
					`collector:`,
					`  addr: ":9308"`,
					`auth:`,
					`  enabled: false`,
					`  server_secret: ""`,
					`  keys: []`,
					`duckdb:`,
					`  path: ./loza.db`,
				}, "\n"),
			},
			wantErr: "storage encryption key is required",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			err := validateCollectorDocYAMLBlock(t, tc.relPath, tc.block)
			if err == nil {
				t.Fatalf("expected validation error containing %q, got nil", tc.wantErr)
			}
			if !strings.Contains(err.Error(), tc.wantErr) {
				t.Fatalf("expected error containing %q, got: %v", tc.wantErr, err)
			}
		})
	}
}

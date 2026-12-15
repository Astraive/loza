package cli

import (
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"

	"github.com/astraive/loza/cli/internal/commands"
	"github.com/astraive/loza/cli/internal/config"
)

func TestSplitGlobalFlags(t *testing.T) {
	tests := []struct {
		name        string
		args        []string
		wantArgs    []string
		wantVerbose bool
		wantFormat  string
	}{
		{
			name:       "emit sample output path is preserved",
			args:       []string{"emit", "sample", "--output", "/tmp/x.json", "--print"},
			wantArgs:   []string{"emit", "sample", "--output", "/tmp/x.json", "--print"},
			wantFormat: "text",
		},
		{
			name:       "schema fetch output path is preserved",
			args:       []string{"schema", "fetch", "--output", "schema.json"},
			wantArgs:   []string{"schema", "fetch", "--output", "schema.json"},
			wantFormat: "text",
		},
		{
			name:       "export output path is preserved",
			args:       []string{"export", "--output", "events.json", "--format", "json"},
			wantArgs:   []string{"export", "--output", "events.json", "--format", "json"},
			wantFormat: "text",
		},
		{
			name:       "dangling output flag is preserved",
			args:       []string{"emit", "sample", "--output"},
			wantArgs:   []string{"emit", "sample", "--output"},
			wantFormat: "text",
		},
		{
			name:       "global format after command is still consumed",
			args:       []string{"status", "--output", "json"},
			wantArgs:   []string{"status"},
			wantFormat: "json",
		},
		{
			name:       "global format before command is consumed",
			args:       []string{"--output", "table", "query", "-q", "SELECT 1"},
			wantArgs:   []string{"query", "-q", "SELECT 1"},
			wantFormat: "table",
		},
		{
			name:       "output equals format is still consumed",
			args:       []string{"--output=json", "status"},
			wantArgs:   []string{"status"},
			wantFormat: "json",
		},
		{
			name:        "verbose is consumed anywhere",
			args:        []string{"--verbose", "status", "--output", "text"},
			wantArgs:    []string{"status"},
			wantVerbose: true,
			wantFormat:  "text",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			gotArgs, gotVerbose, gotFormat := splitGlobalFlags(tt.args)
			if !reflect.DeepEqual(gotArgs, tt.wantArgs) {
				t.Fatalf("remaining args = %q, want %q", gotArgs, tt.wantArgs)
			}
			if gotVerbose != tt.wantVerbose {
				t.Fatalf("verbose = %v, want %v", gotVerbose, tt.wantVerbose)
			}
			if gotFormat != tt.wantFormat {
				t.Fatalf("format = %q, want %q", gotFormat, tt.wantFormat)
			}
		})
	}
}

// TestEmitOutputPathSurvivesGlobalFlagParsing reproduces the reported bug:
// through the real CLI the global parser removes the --output file-path
// argument before EmitCommand can see it.
func TestEmitOutputPathSurvivesGlobalFlagParsing(t *testing.T) {
	path := filepath.Join(t.TempDir(), "sample.json")
	args, _, _ := splitGlobalFlags([]string{"emit", "sample", "--output", path, "--print"})
	if !reflect.DeepEqual(args, []string{"emit", "sample", "--output", path, "--print"}) {
		t.Fatalf("global parser altered args: %q", args)
	}

	cfg := config.Config{CollectorURL: "http://127.0.0.1:9308"}
	if err := commands.EmitCommand(cfg, args[1:]); err != nil {
		t.Fatalf("emit sample: %v", err)
	}
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("sample output file was not written: %v", err)
	}
	if !strings.Contains(string(raw), `"api_version": "v1"`) {
		t.Fatalf("unexpected sample output: %s", raw)
	}
}

func TestExtractGlobalFlagsOutputForms(t *testing.T) {
	tests := []struct {
		name        string
		args        []string
		wantFmt     string
		wantArgs    []string
		wantVerbose bool
	}{
		{
			name:     "equals form with documented literal",
			args:     []string{"--output=json", "query"},
			wantFmt:  "json",
			wantArgs: []string{"query"},
		},
		{
			name:     "equals form with yaml is consumed as a flag",
			args:     []string{"--output=yaml", "config"},
			wantFmt:  "yaml",
			wantArgs: []string{"config"},
		},
		{
			name:     "equals form with csv is consumed as a flag",
			args:     []string{"--output=csv", "query"},
			wantFmt:  "csv",
			wantArgs: []string{"query"},
		},
		{
			name:     "equals form with table",
			args:     []string{"--output=table"},
			wantFmt:  "table",
			wantArgs: nil,
		},
		{
			name:     "space form with yaml",
			args:     []string{"--output", "yaml", "config"},
			wantFmt:  "yaml",
			wantArgs: []string{"config"},
		},
		{
			name:     "last output flag wins across both forms",
			args:     []string{"--output=json", "--output", "csv", "query"},
			wantFmt:  "csv",
			wantArgs: []string{"query"},
		},
		{
			name:        "verbose is preserved alongside equals form",
			args:        []string{"--verbose", "--output=yaml", "version"},
			wantFmt:     "yaml",
			wantArgs:    []string{"version"},
			wantVerbose: true,
		},
		{
			name:     "no output flag keeps the default",
			args:     []string{"status"},
			wantFmt:  "text",
			wantArgs: []string{"status"},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			verbose, gotFmt, gotArgs := extractGlobalFlags(tt.args)
			if gotFmt != tt.wantFmt {
				t.Errorf("output format = %q, want %q", gotFmt, tt.wantFmt)
			}
			if !reflect.DeepEqual(gotArgs, tt.wantArgs) {
				t.Errorf("filtered args = %#v, want %#v", gotArgs, tt.wantArgs)
			}
			if verbose != tt.wantVerbose {
				t.Errorf("verbose = %v, want %v", verbose, tt.wantVerbose)
			}
		})
	}
}

// TestRunEqualsOutputIsNotPositional reproduces the reported behavior: an
// --output=<fmt> value other than json/table/text used to fall through to the
// default case and become the first positional argument, yielding
// "unknown command: --output=yaml". It must now be consumed as a global flag.
func TestRunEqualsOutputIsNotPositional(t *testing.T) {
	for _, value := range []string{"yaml", "csv", "table"} {
		flag := "--output=" + value
		if err := Run([]string{flag, "version"}); err != nil {
			t.Errorf("Run([%q, \"version\"]) = %v, want nil", flag, err)
		}
	}
}

const testDefaults = "" +
	"collector_repo_path: ./collector\n" +
	"cortex_repo_path: ./cortex\n" +
	"spec_repo_path: ./spec\n" +
	"collector_url: http://127.0.0.1:9308\n" +
	"duckdb_path: loza.db\n" +
	"spool_dir: loza-spool\n" +
	"spool_file: spool.ndjson\n" +
	"dlq_path: loza-dlq.ndjson\n"

func writeTestDefaults(t *testing.T, dir, extra string) string {
	t.Helper()
	path := filepath.Join(dir, "loza-cli.defaults.yaml")
	if err := os.WriteFile(path, []byte(testDefaults+extra), 0o600); err != nil {
		t.Fatalf("write defaults: %v", err)
	}
	return path
}

// An invalid config must surface as a fatal error for init, just like every
// other command, instead of being silently replaced by an empty Config{} that
// generates a broken config file.
func TestInitPropagatesConfigLoadError(t *testing.T) {
	dir := t.TempDir()
	defaultsPath := writeTestDefaults(t, dir, "validation_mode: bogus\n")

	t.Setenv("LOZA_CLI_DEFAULTS", defaultsPath)
	t.Setenv("LOZA_CLI_CONFIG", filepath.Join(dir, "no-user-config.yaml"))

	target := filepath.Join(dir, "generated.yaml")
	err := Run([]string{"init", target})
	if err == nil {
		t.Fatal("init with invalid config: expected an error, got nil")
	}
	if !strings.Contains(err.Error(), "load cli config") {
		t.Fatalf("error = %q, want it to wrap the config load error", err)
	}
	if _, statErr := os.Stat(target); !os.IsNotExist(statErr) {
		t.Fatalf("config must not be generated on load error; stat err = %v", statErr)
	}
}

// init must continue to generate a config when the existing config is valid.
func TestInitWithValidConfigStillGenerates(t *testing.T) {
	dir := t.TempDir()
	defaultsPath := writeTestDefaults(t, dir, "")

	t.Setenv("LOZA_CLI_DEFAULTS", defaultsPath)
	t.Setenv("LOZA_CLI_CONFIG", filepath.Join(dir, "no-user-config.yaml"))

	target := filepath.Join(dir, "generated.yaml")
	if err := Run([]string{"init", target}); err != nil {
		t.Fatalf("init with valid config: %v", err)
	}
	if _, statErr := os.Stat(target); statErr != nil {
		t.Fatalf("expected generated config file: %v", statErr)
	}
}

func TestParseGlobalFlagsValid(t *testing.T) {
	tests := []struct {
		name             string
		args             []string
		wantArgs         []string
		wantVerbose      bool
		wantOutputFormat string
	}{
		{
			name:             "bare output format after command",
			args:             []string{"status", "--output", "json"},
			wantArgs:         []string{"status"},
			wantOutputFormat: "json",
		},
		{
			name:             "bare output format before command with verbose",
			args:             []string{"--verbose", "--output", "table", "status", "--limit", "5"},
			wantArgs:         []string{"status", "--limit", "5"},
			wantVerbose:      true,
			wantOutputFormat: "table",
		},
		{
			name:             "equals form",
			args:             []string{"--output=text", "status"},
			wantArgs:         []string{"status"},
			wantOutputFormat: "text",
		},
		{
			name:             "csv is supported by query",
			args:             []string{"query", "--output", "csv", "-q", "SELECT 1"},
			wantArgs:         []string{"query", "-q", "SELECT 1"},
			wantOutputFormat: "csv",
		},
		{
			name:             "yaml global format",
			args:             []string{"--output=yaml", "version"},
			wantArgs:         []string{"version"},
			wantOutputFormat: "yaml",
		},
		{
			name:             "subcommand equals output path is preserved",
			args:             []string{"emit", "sample", "--output=/tmp/x.json"},
			wantArgs:         []string{"emit", "sample", "--output=/tmp/x.json"},
			wantOutputFormat: "text",
		},
		{
			name:             "no output flag defaults to text",
			args:             []string{"status"},
			wantArgs:         []string{"status"},
			wantOutputFormat: "text",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			gotArgs, gotVerbose, gotFormat, err := parseGlobalFlags(tt.args)
			if err != nil {
				t.Fatalf("parseGlobalFlags() unexpected error: %v", err)
			}
			if strings.Join(gotArgs, " ") != strings.Join(tt.wantArgs, " ") {
				t.Errorf("args = %v, want %v", gotArgs, tt.wantArgs)
			}
			if gotVerbose != tt.wantVerbose {
				t.Errorf("verbose = %v, want %v", gotVerbose, tt.wantVerbose)
			}
			if gotFormat != tt.wantOutputFormat {
				t.Errorf("format = %q, want %q", gotFormat, tt.wantOutputFormat)
			}
		})
	}
}

func TestParseGlobalFlagsMissingValue(t *testing.T) {
	_, _, _, err := parseGlobalFlags([]string{"status", "--output"})
	if err == nil {
		t.Fatal("parseGlobalFlags() accepted --output with no value")
	}
	if !strings.Contains(err.Error(), "--output requires a value") {
		t.Fatalf("unexpected error: %v", err)
	}
}

func TestParseGlobalFlagsRejectsFlagAsValue(t *testing.T) {
	_, _, _, err := parseGlobalFlags([]string{"--output", "--verbose", "status"})
	if err == nil {
		t.Fatal("parseGlobalFlags() accepted --verbose as the --output value")
	}
	if !strings.Contains(err.Error(), "--verbose") {
		t.Fatalf("error should name the swallowed flag, got: %v", err)
	}
}

func TestParseGlobalFlagsRejectsInvalidFormat(t *testing.T) {
	for _, args := range [][]string{
		{"status", "--output", "bogus"},
		{"status", "--output=bogus"},
		{"--output", "status"},
		{"--output=unsupported", "version"},
		{"--output=", "version"},
	} {
		_, _, _, err := parseGlobalFlags(args)
		if err == nil {
			t.Fatalf("parseGlobalFlags(%q) accepted an unsupported format", args)
		}
		if !strings.Contains(err.Error(), "invalid output format") {
			t.Fatalf("unexpected error: %v", err)
		}
	}
}

func TestRunRejectsInvalidOutputFlag(t *testing.T) {
	for _, args := range [][]string{
		{"status", "--output"},
		{"--output", "--verbose", "status"},
		{"status", "--output", "bogus"},
	} {
		if err := Run(args); err == nil {
			t.Fatalf("Run(%q) returned nil, want an error", args)
		}
	}
}

func captureCLIOutput(t *testing.T, fn func() error) (stdout string, stderr string, err error) {
	t.Helper()
	outFile, err := os.CreateTemp(t.TempDir(), "cli-stdout-")
	if err != nil {
		t.Fatalf("create stdout capture: %v", err)
	}
	errFile, err := os.CreateTemp(t.TempDir(), "cli-stderr-")
	if err != nil {
		t.Fatalf("create stderr capture: %v", err)
	}
	origStdout, origStderr := os.Stdout, os.Stderr
	os.Stdout = outFile
	os.Stderr = errFile
	defer func() {
		os.Stdout = origStdout
		os.Stderr = origStderr
		_ = outFile.Close()
		_ = errFile.Close()
	}()

	runErr := fn()

	os.Stdout = origStdout
	os.Stderr = origStderr
	_, _ = outFile.Seek(0, io.SeekStart)
	_, _ = errFile.Seek(0, io.SeekStart)
	outBytes, _ := io.ReadAll(outFile)
	errBytes, _ := io.ReadAll(errFile)
	return string(outBytes), string(errBytes), runErr
}

func TestEveryRegisteredCommandHandlesHelpWithoutConfig(t *testing.T) {
	// Point defaults to a non-existent file so any command that calls
	// config.Load() before handling --help/-h/help <cmd> will fail.
	t.Setenv("LOZA_CLI_DEFAULTS", filepath.Join(t.TempDir(), "missing-defaults.yaml"))
	t.Setenv("LOZA_CLI_CONFIG", filepath.Join(t.TempDir(), "missing-config.yaml"))

	for _, cmd := range commandRegistry {
		for _, args := range [][]string{
			{cmd.Name, "--help"},
			{cmd.Name, "-h"},
			{"help", cmd.Name},
		} {
			t.Run(strings.Join(args, "_"), func(t *testing.T) {
				out, _, err := captureCLIOutput(t, func() error {
					return Run(args)
				})
				if err != nil {
					t.Fatalf("Run(%v) returned error %v, want nil", args, err)
				}
				if !strings.Contains(out, "Usage:") || !strings.Contains(out, "loza "+cmd.Name) {
					t.Fatalf("Run(%v) output missing usage for %q:\n%s", args, cmd.Name, out)
				}
			})
		}
	}

	// Verify subcommand help also works without config.
	for _, args := range [][]string{
		{"emit", "sample", "--help"},
		{"deploy", "compose", "-h"},
		{"help", "dlq", "replay"},
		{"version", "--help"},
		{"maturity", "-h"},
	} {
		t.Run(strings.Join(args, "_"), func(t *testing.T) {
			out, _, err := captureCLIOutput(t, func() error {
				return Run(args)
			})
			if err != nil {
				t.Fatalf("Run(%v) returned error %v, want nil", args, err)
			}
			if !strings.Contains(out, "Usage:") {
				t.Fatalf("Run(%v) output missing Usage section:\n%s", args, out)
			}
		})
	}
}

func TestTopLevelHelpOmitsQuarantineAndWatch(t *testing.T) {
	for _, args := range [][]string{nil, {"--help"}, {"-h"}, {"help"}} {
		out, _, err := captureCLIOutput(t, func() error {
			return Run(args)
		})
		if err != nil {
			t.Fatalf("Run(%v) = %v, want nil", args, err)
		}
		for _, forbidden := range []string{"quarantine", "  watch ", "deploy down", "parquet"} {
			if strings.Contains(out, forbidden) {
				t.Fatalf("top-level help for %v must not contain %q:\n%s", args, forbidden, out)
			}
		}
		for _, required := range []string{"tail", "dlq", "deploy", "export", "init", "doctor"} {
			if !strings.Contains(out, "  "+required) {
				t.Fatalf("top-level help for %v missing command %q:\n%s", args, required, out)
			}
		}
	}
}

func TestQuarantineCommandRemoved(t *testing.T) {
	err := Run([]string{"quarantine", "list"})
	if err == nil {
		t.Fatal("expected unknown command error for 'loza quarantine', got nil")
	}
	if !strings.Contains(err.Error(), "unknown command: quarantine") {
		t.Fatalf("unexpected error for 'loza quarantine': %v", err)
	}
}

func TestWatchAliasDeprecatesAndMatchesTail(t *testing.T) {
	const line = `{"level":"info","timestamp":"2026-01-02T03:04:05Z","service":"api","event":"http.request"}`
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/collectors/default/tail" {
			t.Errorf("unexpected path %s", r.URL.Path)
		}
		if r.Header.Get("X-Loza-Env") != "default" {
			t.Errorf("X-Loza-Env = %q, want default", r.Header.Get("X-Loza-Env"))
		}
		if got := r.URL.Query().Get("service"); got != "api" {
			t.Errorf("service filter = %q, want %q", got, "api")
		}
		_, _ = w.Write([]byte(line + "\n"))
	}))
	defer srv.Close()

	dir := t.TempDir()
	defaultsPath := filepath.Join(dir, "loza-cli.defaults.yaml")
	if err := os.WriteFile(defaultsPath, []byte(""+
		"collector_repo_path: ./collector\n"+
		"spec_repo_path: ./spec\n"+
		"collector_url: "+srv.URL+"\n"+
		"duckdb_path: loza.db\n"+
		"spool_dir: loza-spool\n"+
		"spool_file: spool.ndjson\n"+
		"dlq_path: loza-dlq.ndjson\n"), 0o600); err != nil {
		t.Fatalf("write defaults: %v", err)
	}
	t.Setenv("LOZA_CLI_DEFAULTS", defaultsPath)
	t.Setenv("LOZA_CLI_CONFIG", filepath.Join(dir, "no-user-config.yaml"))

	watchOut, watchErr, err := captureCLIOutput(t, func() error {
		return Run([]string{"watch", "--service", "api"})
	})
	if err != nil {
		t.Fatalf("Run(watch): %v", err)
	}
	tailOut, tailErr, err := captureCLIOutput(t, func() error {
		return Run([]string{"tail", "--service", "api"})
	})
	if err != nil {
		t.Fatalf("Run(tail): %v", err)
	}

	if !strings.Contains(watchErr, "deprecated") || !strings.Contains(watchErr, "loza tail") {
		t.Fatalf("watch stderr = %q, want deprecation warning referencing 'loza tail'", watchErr)
	}
	if tailErr != "" {
		t.Fatalf("unexpected tail stderr: %q", tailErr)
	}
	if watchOut != tailOut {
		t.Fatalf("watch stdout = %q, want identical output to tail %q", watchOut, tailOut)
	}
}

func TestPrintHelpDocumentsLQLQueryDefault(t *testing.T) {
	file, err := os.CreateTemp(t.TempDir(), "loza-help-")
	if err != nil {
		t.Fatalf("create output capture: %v", err)
	}
	originalStdout := os.Stdout
	os.Stdout = file
	t.Cleanup(func() {
		os.Stdout = originalStdout
		_ = file.Close()
	})

	printHelp()

	os.Stdout = originalStdout
	if _, err := file.Seek(0, io.SeekStart); err != nil {
		t.Fatalf("rewind output capture: %v", err)
	}
	raw, err := io.ReadAll(file)
	if err != nil {
		t.Fatalf("read output capture: %v", err)
	}
	helpText := string(raw)
	const want = "query        Query events via LQL"
	if !strings.Contains(helpText, want) {
		t.Fatalf("printHelp() output does not contain %q:\n%s", want, helpText)
	}
	if strings.Contains(helpText, "--raw-sql") {
		t.Fatalf("printHelp() output must not advertise removed --raw-sql flag:\n%s", helpText)
	}
}

func TestRunGlobalDSNAndScopePrecedence(t *testing.T) {
	var gotPath, gotEnv, gotService, gotAuth string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotPath = r.URL.Path
		gotEnv = r.Header.Get("X-Loza-Env")
		gotService = r.Header.Get("X-Loza-Service")
		gotAuth = r.Header.Get("Authorization")
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"status":"ok"}`))
	}))
	defer srv.Close()

	dir := t.TempDir()
	// Intentionally point config collector_url to an unrelated port so the DSN
	// endpoint must be selected and registered with client.SetAllowedOrigins.
	defaultsPath := writeTestDefaults(t, dir, "")
	t.Setenv("LOZA_CLI_DEFAULTS", defaultsPath)
	t.Setenv("LOZA_CLI_CONFIG", filepath.Join(dir, "no-user-config.yaml"))
	t.Setenv("LOZA_API_KEY", "test-secret-key")

	hostPort := strings.TrimPrefix(srv.URL, "http://")
	envDSN := "loza://" + hostPort + "/from-env?env=staging&service=billing"
	t.Setenv("LOZA_DSN", envDSN)

	// 1. LOZA_DSN supplies endpoint, collector, env, service, and registers origin for auth.
	_, _, err := captureCLIOutput(t, func() error {
		return Run([]string{"status"})
	})
	if err != nil {
		t.Fatalf("Run(status with LOZA_DSN): %v", err)
	}
	if gotPath != "/collectors/from-env/status" {
		t.Fatalf("path = %q, want /collectors/from-env/status", gotPath)
	}
	if gotEnv != "staging" {
		t.Fatalf("X-Loza-Env = %q, want staging", gotEnv)
	}
	if gotService != "billing" {
		t.Fatalf("X-Loza-Service = %q, want billing", gotService)
	}
	if gotAuth != "Bearer test-secret-key" {
		t.Fatalf("Authorization = %q, want Bearer test-secret-key", gotAuth)
	}

	// 2. Explicit --dsn, --collector, and --env override LOZA_DSN.
	flagDSN := "loza://" + hostPort + "/from-flag?env=qa&service=checkout"
	_, _, err = captureCLIOutput(t, func() error {
		return Run([]string{"--dsn", flagDSN, "--collector", "override-slug", "--env", "prod", "status"})
	})
	if err != nil {
		t.Fatalf("Run(status with explicit flags): %v", err)
	}
	if gotPath != "/collectors/override-slug/status" {
		t.Fatalf("path = %q, want /collectors/override-slug/status", gotPath)
	}
	if gotEnv != "prod" {
		t.Fatalf("X-Loza-Env = %q, want prod", gotEnv)
	}
	if gotService != "checkout" {
		t.Fatalf("X-Loza-Service = %q, want checkout", gotService)
	}
}

func TestRunRejectsPlainSecretFlags(t *testing.T) {
	called := false
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		called = true
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()

	dir := t.TempDir()
	defaultsPath := filepath.Join(dir, "loza-cli.defaults.yaml")
	if err := os.WriteFile(defaultsPath, []byte(""+
		"collector_repo_path: ./collector\n"+
		"spec_repo_path: ./spec\n"+
		"collector_url: "+srv.URL+"\n"+
		"duckdb_path: loza.db\n"+
		"spool_dir: loza-spool\n"+
		"spool_file: spool.ndjson\n"+
		"dlq_path: loza-dlq.ndjson\n"), 0o600); err != nil {
		t.Fatalf("write defaults: %v", err)
	}
	t.Setenv("LOZA_CLI_DEFAULTS", defaultsPath)
	t.Setenv("LOZA_CLI_CONFIG", filepath.Join(dir, "no-user-config.yaml"))

	for _, args := range [][]string{
		{"--api-key", "secret", "status"},
		{"--api-key=secret", "status"},
		{"--password", "secret", "status"},
		{"--password=secret", "status"},
	} {
		err := Run(args)
		if err == nil {
			t.Fatalf("Run(%v) returned nil, want error", args)
		}
		if !strings.Contains(err.Error(), "not supported") {
			t.Fatalf("Run(%v) error = %q, want 'not supported'", args, err)
		}
	}
	if called {
		t.Fatal("rejected secret flags must not send HTTP requests")
	}
}

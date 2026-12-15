package core

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

type configManifest struct {
	ConfigPrecedence []string `json:"config_precedence"`
}

type configPrecedenceFixture struct {
	Name  string `json:"name"`
	Cases []struct {
		ID         string            `json:"id"`
		FileConfig map[string]string `json:"file_config"`
		CodeConfig map[string]string `json:"code_config"`
		Env        map[string]string `json:"env"`
		Expected   map[string]string `json:"expected"`
	} `json:"cases"`
}

type homeConfigDiscoveryFixture struct {
	Name             string            `json:"name"`
	HomeRelativePath string            `json:"home_relative_path"`
	HomeConfig       map[string]string `json:"home_config"`
	CwdConfig        map[string]string `json:"cwd_config"`
	ExpectedHomeOnly map[string]string `json:"expected_home_only"`
	ExpectedWithCwd  map[string]string `json:"expected_with_cwd"`
}

type canonicalEnvVarsFixture struct {
	Name              string            `json:"name"`
	CanonicalEnv      map[string]string `json:"canonical_env"`
	ExpectedCanonical map[string]string `json:"expected_canonical"`
	UnprefixedEnv     map[string]string `json:"unprefixed_env"`
}

type defaultTimeoutFixture struct {
	Name              string `json:"name"`
	ExpectedTimeoutMs int    `json:"expected_timeout_ms"`
}

type malformedDSNFixture struct {
	Name        string   `json:"name"`
	InvalidDSNs []string `json:"invalid_dsns"`
}

func clearAllLozaEnv(t *testing.T) {
	t.Helper()
	for _, entry := range os.Environ() {
		key, _, ok := strings.Cut(entry, "=")
		if ok && strings.HasPrefix(key, "LOZA_") {
			t.Setenv(key, "")
		}
	}
}

func writeYAMLMap(t *testing.T, path string, values map[string]string) {
	t.Helper()
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		t.Fatalf("MkdirAll(%q): %v", path, err)
	}
	var b strings.Builder
	for k, v := range values {
		b.WriteString(k)
		b.WriteString(": ")
		b.WriteString(v)
		b.WriteByte('\n')
	}
	if err := os.WriteFile(path, []byte(b.String()), 0o600); err != nil {
		t.Fatalf("WriteFile(%q): %v", path, err)
	}
}

func TestConfigConformanceFixtures(t *testing.T) {
	manifestPath := filepath.Join("..", "..", "..", "..", "spec", "conformance", "manifest.json")
	rawManifest, err := os.ReadFile(manifestPath)
	if err != nil {
		t.Fatalf("read manifest: %v", err)
	}
	var manifest configManifest
	if err := json.Unmarshal(rawManifest, &manifest); err != nil {
		t.Fatalf("parse manifest: %v", err)
	}
	if len(manifest.ConfigPrecedence) == 0 {
		t.Fatal("manifest.json must declare config_precedence fixtures")
	}

	defaultsPath, err := filepath.Abs(filepath.Join("..", "..", "loza-go.defaults.yaml"))
	if err != nil {
		t.Fatalf("resolve defaults path: %v", err)
	}
	manifestDir := filepath.Dir(manifestPath)

	for _, rel := range manifest.ConfigPrecedence {
		fixturePath := filepath.Join(manifestDir, filepath.FromSlash(rel))
		data, err := os.ReadFile(fixturePath)
		if err != nil {
			t.Fatalf("read fixture %q: %v", fixturePath, err)
		}
		var header struct {
			Name string `json:"name"`
		}
		if err := json.Unmarshal(data, &header); err != nil {
			t.Fatalf("parse fixture header %q: %v", fixturePath, err)
		}

		switch header.Name {
		case "config_precedence_four_layers":
			var fx configPrecedenceFixture
			if err := json.Unmarshal(data, &fx); err != nil {
				t.Fatalf("parse precedence fixture: %v", err)
			}
			for _, tc := range fx.Cases {
				t.Run(tc.ID, func(t *testing.T) {
					clearAllLozaEnv(t)
					t.Setenv("LOZA_GO_DEFAULTS", defaultsPath)
					tmp := t.TempDir()
					home := filepath.Join(tmp, "home")
					cwd := filepath.Join(tmp, "cwd")
					if err := os.MkdirAll(cwd, 0o755); err != nil {
						t.Fatalf("mkdir cwd: %v", err)
					}
					t.Setenv("HOME", home)
					t.Setenv("USERPROFILE", home)
					t.Chdir(cwd)

					if len(tc.FileConfig) > 0 {
						writeYAMLMap(t, filepath.Join(home, ".loza", "config.yaml"), tc.FileConfig)
					}
					for k, v := range tc.Env {
						t.Setenv(k, v)
					}

					codeCfg := Config{
						Service:      tc.CodeConfig["service"],
						CollectorURL: tc.CodeConfig["collector_url"],
						Environment:  tc.CodeConfig["environment"],
						Sinks:        []Sink{NoopSink()},
					}
					if lvl, ok := tc.CodeConfig["level"]; ok && lvl != "" {
						codeCfg.Level = ParseLevel(lvl)
					}

					logger, err := NewClient(codeCfg)
					if err != nil {
						t.Fatalf("NewClient() error = %v", err)
					}
					defer func() { _ = logger.Shutdown(context.Background()) }()

					if want, ok := tc.Expected["service"]; ok && logger.cfg.Service != want {
						t.Errorf("Service = %q, want %q", logger.cfg.Service, want)
					}
					if want, ok := tc.Expected["collector_url"]; ok && logger.cfg.CollectorURL != want {
						t.Errorf("CollectorURL = %q, want %q", logger.cfg.CollectorURL, want)
					}
					if want, ok := tc.Expected["environment"]; ok && logger.cfg.Environment != want {
						t.Errorf("Environment = %q, want %q", logger.cfg.Environment, want)
					}
					if want, ok := tc.Expected["level"]; ok && logger.cfg.Level.String() != want {
						t.Errorf("Level = %q, want %q", logger.cfg.Level.String(), want)
					}
				})
			}

		case "home_config_discovery":
			var fx homeConfigDiscoveryFixture
			if err := json.Unmarshal(data, &fx); err != nil {
				t.Fatalf("parse home_config_discovery fixture: %v", err)
			}
			t.Run("home_only", func(t *testing.T) {
				clearAllLozaEnv(t)
				t.Setenv("LOZA_GO_DEFAULTS", defaultsPath)
				tmp := t.TempDir()
				home := filepath.Join(tmp, "home")
				cwd := filepath.Join(tmp, "cwd")
				if err := os.MkdirAll(cwd, 0o755); err != nil {
					t.Fatalf("mkdir cwd: %v", err)
				}
				t.Setenv("HOME", home)
				t.Setenv("USERPROFILE", home)
				t.Chdir(cwd)

				writeYAMLMap(t, filepath.Join(home, filepath.FromSlash(fx.HomeRelativePath)), fx.HomeConfig)

				logger, err := NewClient(Config{Sinks: []Sink{NoopSink()}})
				if err != nil {
					t.Fatalf("NewClient() error = %v", err)
				}
				defer func() { _ = logger.Shutdown(context.Background()) }()

				if logger.cfg.Service != fx.ExpectedHomeOnly["service"] {
					t.Errorf("Service = %q, want %q", logger.cfg.Service, fx.ExpectedHomeOnly["service"])
				}
				if logger.cfg.CollectorURL != fx.ExpectedHomeOnly["collector_url"] {
					t.Errorf("CollectorURL = %q, want %q", logger.cfg.CollectorURL, fx.ExpectedHomeOnly["collector_url"])
				}
				if logger.cfg.Environment != fx.ExpectedHomeOnly["environment"] {
					t.Errorf("Environment = %q, want %q", logger.cfg.Environment, fx.ExpectedHomeOnly["environment"])
				}
			})
			t.Run("cwd_overrides_home", func(t *testing.T) {
				clearAllLozaEnv(t)
				t.Setenv("LOZA_GO_DEFAULTS", defaultsPath)
				tmp := t.TempDir()
				home := filepath.Join(tmp, "home")
				cwd := filepath.Join(tmp, "cwd")
				if err := os.MkdirAll(cwd, 0o755); err != nil {
					t.Fatalf("mkdir cwd: %v", err)
				}
				t.Setenv("HOME", home)
				t.Setenv("USERPROFILE", home)
				t.Chdir(cwd)

				writeYAMLMap(t, filepath.Join(home, filepath.FromSlash(fx.HomeRelativePath)), fx.HomeConfig)
				writeYAMLMap(t, filepath.Join(cwd, "loza.yaml"), fx.CwdConfig)

				logger, err := NewClient(Config{Sinks: []Sink{NoopSink()}})
				if err != nil {
					t.Fatalf("NewClient() error = %v", err)
				}
				defer func() { _ = logger.Shutdown(context.Background()) }()

				if logger.cfg.Service != fx.ExpectedWithCwd["service"] {
					t.Errorf("Service = %q, want %q", logger.cfg.Service, fx.ExpectedWithCwd["service"])
				}
				if logger.cfg.CollectorURL != fx.ExpectedWithCwd["collector_url"] {
					t.Errorf("CollectorURL = %q, want %q", logger.cfg.CollectorURL, fx.ExpectedWithCwd["collector_url"])
				}
			})

		case "canonical_env_vars":
			var fx canonicalEnvVarsFixture
			if err := json.Unmarshal(data, &fx); err != nil {
				t.Fatalf("parse canonical_env_vars fixture: %v", err)
			}
			t.Run("canonical_env", func(t *testing.T) {
				clearAllLozaEnv(t)
				t.Setenv("LOZA_GO_DEFAULTS", defaultsPath)
				tmp := t.TempDir()
				t.Setenv("HOME", tmp)
				t.Setenv("USERPROFILE", tmp)
				t.Chdir(tmp)

				for k, v := range fx.CanonicalEnv {
					t.Setenv(k, v)
				}

				logger, err := NewClient(Config{Sinks: []Sink{NoopSink()}})
				if err != nil {
					t.Fatalf("NewClient() error = %v", err)
				}
				defer func() { _ = logger.Shutdown(context.Background()) }()

				if logger.cfg.Service != fx.ExpectedCanonical["service"] {
					t.Errorf("Service = %q, want %q", logger.cfg.Service, fx.ExpectedCanonical["service"])
				}
				if logger.cfg.Level.String() != fx.ExpectedCanonical["level"] {
					t.Errorf("Level = %q, want %q", logger.cfg.Level.String(), fx.ExpectedCanonical["level"])
				}
				if logger.cfg.APIKey != fx.ExpectedCanonical["api_key"] {
					t.Errorf("APIKey = %q, want %q", logger.cfg.APIKey, fx.ExpectedCanonical["api_key"])
				}
				if logger.cfg.CollectorURL != fx.ExpectedCanonical["collector_url"] {
					t.Errorf("CollectorURL = %q, want %q", logger.cfg.CollectorURL, fx.ExpectedCanonical["collector_url"])
				}
			})
			t.Run("unprefixed_ignored", func(t *testing.T) {
				clearAllLozaEnv(t)
				t.Setenv("LOZA_GO_DEFAULTS", defaultsPath)
				tmp := t.TempDir()
				t.Setenv("HOME", tmp)
				t.Setenv("USERPROFILE", tmp)
				t.Chdir(tmp)

				for k, v := range fx.UnprefixedEnv {
					t.Setenv(k, v)
				}

				logger, err := NewClient(Config{
					Service: "code-svc",
					Sinks:   []Sink{NoopSink()},
				})
				if err != nil {
					t.Fatalf("NewClient() error = %v", err)
				}
				defer func() { _ = logger.Shutdown(context.Background()) }()

				if logger.cfg.Service != "code-svc" {
					t.Errorf("Service = %q, want %q (unprefixed SERVICE must be ignored)", logger.cfg.Service, "code-svc")
				}
				if logger.cfg.APIKey != "" {
					t.Errorf("APIKey = %q, want empty (unprefixed API_KEY must be ignored)", logger.cfg.APIKey)
				}
				if logger.cfg.Level != LevelInfo {
					t.Errorf("Level = %q, want info (unprefixed LOG_LEVEL must be ignored)", logger.cfg.Level.String())
				}
			})

		case "default_timeout":
			var fx defaultTimeoutFixture
			if err := json.Unmarshal(data, &fx); err != nil {
				t.Fatalf("parse default_timeout fixture: %v", err)
			}
			t.Run("default_timeout_5000ms", func(t *testing.T) {
				clearAllLozaEnv(t)
				t.Setenv("LOZA_GO_DEFAULTS", defaultsPath)
				tmp := t.TempDir()
				t.Setenv("HOME", tmp)
				t.Setenv("USERPROFILE", tmp)
				t.Chdir(tmp)

				logger, err := NewClient(Config{
					Service: "timeout-svc",
					Sinks:   []Sink{NoopSink()},
				})
				if err != nil {
					t.Fatalf("NewClient() error = %v", err)
				}
				defer func() { _ = logger.Shutdown(context.Background()) }()

				want := time.Duration(fx.ExpectedTimeoutMs) * time.Millisecond
				if logger.cfg.Timeout != want {
					t.Errorf("Timeout = %v, want %v", logger.cfg.Timeout, want)
				}
			})

		case "malformed_dsn":
			var fx malformedDSNFixture
			if err := json.Unmarshal(data, &fx); err != nil {
				t.Fatalf("parse malformed_dsn fixture: %v", err)
			}
			for _, badDSN := range fx.InvalidDSNs {
				t.Run("reject_"+badDSN, func(t *testing.T) {
					clearAllLozaEnv(t)
					t.Setenv("LOZA_GO_DEFAULTS", defaultsPath)
					tmp := t.TempDir()
					t.Setenv("HOME", tmp)
					t.Setenv("USERPROFILE", tmp)
					t.Chdir(tmp)
					t.Setenv("LOZA_DSN", badDSN)

					logger, err := NewClient(Config{
						Service: "dsn-svc",
						Sinks:   []Sink{NoopSink()},
					})
					if logger != nil {
						_ = logger.Shutdown(context.Background())
					}
					if err == nil {
						t.Errorf("NewClient() with malformed LOZA_DSN=%q returned nil error, want error", badDSN)
					}
				})
			}

		default:
			t.Fatalf("unhandled config conformance fixture %q", header.Name)
		}
	}
}

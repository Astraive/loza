package config

import (
	"os"
	"path/filepath"
	"strings"

	lozacli "github.com/astraive/loza/cli"
	"gopkg.in/yaml.v3"
)

type Config struct {
	CollectorRepoPath string        `yaml:"collector_repo_path"`
	CortexRepoPath    string        `yaml:"cortex_repo_path"`
	SpecRepoPath      string        `yaml:"spec_repo_path"`
	CollectorURL      string        `yaml:"collector_url"`
	DSN               string        `yaml:"dsn,omitempty"`
	Collector         string        `yaml:"collector"`
	Env               string        `yaml:"env"`
	Service           string        `yaml:"service,omitempty"`
	DuckDBPath        string        `yaml:"duckdb_path"`
	SpoolDir          string        `yaml:"spool_dir"`
	SpoolFile         string        `yaml:"spool_file"`
	DLQPath           string        `yaml:"dlq_path"`
	ValidationMode    string        `yaml:"validation_mode"`
	Cortex            *CortexConfig `yaml:"cortex,omitempty"`
}

type CortexConfig struct {
	URL    string `yaml:"url"`
	APIKey string `yaml:"api_key"`
}

// Default returns the built-in defaults loaded from the defaults file.
// It returns an error instead of panicking when the defaults file is missing
// or malformed, so callers can handle a recoverable read failure.
func Default() (Config, error) {
	return loadDefaults()
}

func Load() (Config, error) {
	cfg, err := loadDefaults()
	if err != nil {
		return Config{}, err
	}
	configPath := os.Getenv("LOZA_CLI_CONFIG")
	if configPath == "" {
		configPath = ".loza-cli.yaml"
	}
	if _, err := os.Stat(configPath); err == nil {
		raw, readErr := os.ReadFile(configPath)
		if readErr != nil {
			return Config{}, readErr
		}
		if err := yaml.Unmarshal(raw, &cfg); err != nil {
			return Config{}, err
		}
	} else if !os.IsNotExist(err) {
		return Config{}, err
	}
	if strings.TrimSpace(cfg.CollectorRepoPath) != "" {
		cfg.CollectorRepoPath = filepath.Clean(cfg.CollectorRepoPath)
	}
	if strings.TrimSpace(cfg.CortexRepoPath) != "" {
		cfg.CortexRepoPath = filepath.Clean(cfg.CortexRepoPath)
	}
	if strings.TrimSpace(cfg.SpecRepoPath) != "" {
		cfg.SpecRepoPath = filepath.Clean(cfg.SpecRepoPath)
	}
	cfg.ValidationMode = strings.ToLower(strings.TrimSpace(cfg.ValidationMode))
	return cfg, Validate(cfg)
}

func loadDefaults() (Config, error) {
	if override := strings.TrimSpace(os.Getenv("LOZA_CLI_DEFAULTS")); override != "" {
		raw, err := os.ReadFile(override)
		if err != nil {
			return Config{}, err
		}
		var cfg Config
		if err := yaml.Unmarshal(raw, &cfg); err != nil {
			return Config{}, err
		}
		return cfg, nil
	}

	raw := lozacli.DefaultConfigYAML
	if path, ok := findDefaultsFile(); ok {
		fileRaw, err := os.ReadFile(path)
		if err != nil {
			return Config{}, err
		}
		raw = fileRaw
	}
	var cfg Config
	if err := yaml.Unmarshal(raw, &cfg); err != nil {
		return Config{}, err
	}
	return cfg, nil
}

func findDefaultsFile() (string, bool) {
	candidates := []string{
		"loza-cli.defaults.yaml",
		filepath.Join("..", "loza-cli.defaults.yaml"),
		filepath.Join("..", "..", "loza-cli.defaults.yaml"),
	}
	for _, candidate := range candidates {
		if _, err := os.Stat(candidate); err == nil {
			return candidate, true
		}
	}

	exe, err := os.Executable()
	if err == nil {
		dir := filepath.Dir(exe)
		for i := 0; i < 4; i++ {
			candidate := filepath.Join(dir, "loza-cli.defaults.yaml")
			if _, statErr := os.Stat(candidate); statErr == nil {
				return candidate, true
			}
			dir = filepath.Dir(dir)
		}
	}
	return "", false
}

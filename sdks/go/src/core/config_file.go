package core

import (
	"errors"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"strings"
	"time"
)

// FileConfig is the YAML-serializable representation of SDK configuration.
// It maps to the loza.yaml file format.
type FileConfig struct {
	CollectorURL      string `yaml:"collector_url"`
	ServiceName       string `yaml:"service_name"`
	ServiceVersion    string `yaml:"service_version"`
	Environment       string `yaml:"environment"`
	Level             string `yaml:"level"`
	APIKey            string `yaml:"api_key"`
	TenantID          string `yaml:"tenant_id"`
	BatchSize         int    `yaml:"batch_size"`
	FlushInterval     string `yaml:"flush_interval"`
	MaxBufferSize     int    `yaml:"max_buffer_size"`
	MaxRetries        int    `yaml:"max_retries"`
	MaxBackoff        string `yaml:"max_backoff"`
	Timeout           string `yaml:"timeout"`
	ConnectionTimeout string `yaml:"connection_timeout"`
	EnableCompression *bool  `yaml:"enable_compression"`
	StrictMode        string `yaml:"strict_mode"`
	DuplicatePolicy   string `yaml:"duplicate_policy"`
}

// ErrConfigFileNotFound is returned when no config file is found.
var ErrConfigFileNotFound = errors.New("loza: config file not found")

// LoadFromFile loads configuration from a loza.yaml or ~/.loza/config.yaml file.
// If path is empty, it searches for loza.yaml in the current directory,
// then in the user's home directory (~/.loza/config.yaml).
//
// Returns ErrConfigFileNotFound if no config file is found.
// Returns a parse error if the file exists but cannot be parsed.
//
// This implements Requirement 32.3.
func LoadFromFile(path string) (FileConfig, error) {
	if path == "" {
		var err error
		path, err = findConfigFile()
		if err != nil {
			return FileConfig{}, fmt.Errorf("loza: discover config file: %w", err)
		}
	}
	if path == "" {
		return FileConfig{}, ErrConfigFileNotFound
	}

	data, err := os.ReadFile(path)
	if err != nil {
		if os.IsNotExist(err) {
			return FileConfig{}, ErrConfigFileNotFound
		}
		return FileConfig{}, fmt.Errorf("loza: read config file %q: %w", path, err)
	}

	var fc FileConfig
	if err := parseYAML(data, &fc); err != nil {
		return FileConfig{}, fmt.Errorf("loza: parse config file %q: %w", path, err)
	}
	return fc, nil
}

// LoadDefaultsFile loads repo-level SDK defaults from loza-go.defaults.yaml.
func LoadDefaultsFile() (FileConfig, error) {
	path := findDefaultsConfigFile()
	data, err := os.ReadFile(path)
	if err != nil {
		return FileConfig{}, fmt.Errorf("loza: read defaults file %q: %w", path, err)
	}

	var fc FileConfig
	if err := parseYAML(data, &fc); err != nil {
		return FileConfig{}, fmt.Errorf("loza: parse defaults file %q: %w", path, err)
	}
	return fc, nil
}

// findConfigFile searches for loza.yaml in standard locations.
func findConfigFile() (string, error) {
	const currentDirPath = "loza.yaml"
	if _, err := os.Stat(currentDirPath); err == nil {
		return currentDirPath, nil
	} else if !errors.Is(err, os.ErrNotExist) {
		return "", fmt.Errorf("loza: stat config file %q: %w", currentDirPath, err)
	}

	home, err := os.UserHomeDir()
	if err != nil {
		return "", fmt.Errorf("loza: resolve user home directory for config file: %w", err)
	}
	homePath := filepath.Join(home, ".loza", "config.yaml")
	if _, err := os.Stat(homePath); err == nil {
		return homePath, nil
	} else if !errors.Is(err, os.ErrNotExist) {
		return "", fmt.Errorf("loza: stat config file %q: %w", homePath, err)
	}
	return "", nil
}

func findDefaultsConfigFile() string {
	if override := strings.TrimSpace(os.Getenv("LOZA_GO_DEFAULTS")); override != "" {
		return override
	}

	candidates := []string{
		"loza-go.defaults.yaml",
		filepath.Join("..", "loza-go.defaults.yaml"),
		filepath.Join("..", "..", "loza-go.defaults.yaml"),
	}
	for _, candidate := range candidates {
		if _, err := os.Stat(candidate); err == nil {
			return candidate
		}
	}

	if exe, err := os.Executable(); err == nil {
		dir := filepath.Dir(exe)
		for i := 0; i < 5; i++ {
			candidate := filepath.Join(dir, "loza-go.defaults.yaml")
			if _, statErr := os.Stat(candidate); statErr == nil {
				return candidate
			}
			dir = filepath.Dir(dir)
		}
	}
	return "loza-go.defaults.yaml"
}

// mergeFileConfig applies file-based config values to base, only overriding
// zero-value fields (file config has lower precedence than env vars).
func mergeFileConfig(base Config, fc FileConfig) Config {
	if fc.CollectorURL != "" && base.CollectorURL == "" {
		base.CollectorURL = fc.CollectorURL
	}
	if fc.ServiceName != "" && base.Service == "" {
		base.Service = fc.ServiceName
	}
	if fc.ServiceVersion != "" && base.Version == "" {
		base.Version = fc.ServiceVersion
	}
	if fc.Environment != "" && base.Environment == "" {
		base.Environment = fc.Environment
	}
	if fc.Level != "" {
		if lvl, err := parseLevelStrict(fc.Level); err == nil {
			base.Level = lvl
		}
	}
	if fc.APIKey != "" && base.APIKey == "" {
		base.APIKey = fc.APIKey
	}
	if fc.TenantID != "" && base.TenantID == "" {
		base.TenantID = fc.TenantID
	}
	if fc.BatchSize > 0 && base.BatchSize == 0 {
		base.BatchSize = fc.BatchSize
	}
	if fc.FlushInterval != "" && base.FlushInterval == 0 {
		if d, err := time.ParseDuration(fc.FlushInterval); err == nil {
			base.FlushInterval = d
		}
	}
	if fc.MaxBufferSize > 0 && base.MaxBufferSize == 0 {
		base.MaxBufferSize = fc.MaxBufferSize
	}
	if fc.MaxRetries > 0 && base.MaxRetries == 0 {
		base.MaxRetries = fc.MaxRetries
	}
	if fc.MaxBackoff != "" && base.MaxBackoff == 0 {
		if d, err := time.ParseDuration(fc.MaxBackoff); err == nil {
			base.MaxBackoff = d
		}
	}
	if fc.Timeout != "" && base.Timeout == 0 {
		if d, err := time.ParseDuration(fc.Timeout); err == nil {
			base.Timeout = d
		}
	}
	if fc.ConnectionTimeout != "" && base.ConnectionTimeout == 0 {
		if d, err := time.ParseDuration(fc.ConnectionTimeout); err == nil {
			base.ConnectionTimeout = d
		}
	}
	// Like every other field above, apply the file value only while base is
	// still at its zero value. A non-zero base (e.g. the documented default of
	// true) has higher precedence and must not be reset by loza.yaml.
	if fc.EnableCompression != nil && !base.EnableCompression {
		base.EnableCompression = *fc.EnableCompression
	}
	if fc.StrictMode != "" && base.StrictMode == "" {
		if parsed, err := ParseStrictMode(fc.StrictMode); err == nil {
			base.StrictMode = parsed
		} else {
			base.StrictMode = StrictMode(fc.StrictMode)
		}
	}
	if fc.DuplicatePolicy != "" && !base.codeSetDuplicatePolicy && base.DuplicateFieldPolicy == CanonicalWins {
		if parsed, err := ParseDuplicateFieldPolicy(fc.DuplicatePolicy); err == nil {
			base.DuplicateFieldPolicy = parsed
			base.codeSetDuplicatePolicy = true
		} else {
			base.duplicatePolicyErr = err
		}
	}
	return base
}

func overlayFileConfig(base, override FileConfig) FileConfig {
	if override.CollectorURL != "" {
		base.CollectorURL = override.CollectorURL
	}
	if override.ServiceName != "" {
		base.ServiceName = override.ServiceName
	}
	if override.ServiceVersion != "" {
		base.ServiceVersion = override.ServiceVersion
	}
	if override.Environment != "" {
		base.Environment = override.Environment
	}
	if override.Level != "" {
		base.Level = override.Level
	}
	if override.APIKey != "" {
		base.APIKey = override.APIKey
	}
	if override.TenantID != "" {
		base.TenantID = override.TenantID
	}
	if override.BatchSize > 0 {
		base.BatchSize = override.BatchSize
	}
	if override.FlushInterval != "" {
		base.FlushInterval = override.FlushInterval
	}
	if override.MaxBufferSize > 0 {
		base.MaxBufferSize = override.MaxBufferSize
	}
	if override.MaxRetries > 0 {
		base.MaxRetries = override.MaxRetries
	}
	if override.MaxBackoff != "" {
		base.MaxBackoff = override.MaxBackoff
	}
	if override.Timeout != "" {
		base.Timeout = override.Timeout
	}
	if override.ConnectionTimeout != "" {
		base.ConnectionTimeout = override.ConnectionTimeout
	}
	if override.EnableCompression != nil {
		base.EnableCompression = override.EnableCompression
	}
	if override.StrictMode != "" {
		base.StrictMode = override.StrictMode
	}
	if override.DuplicatePolicy != "" {
		base.DuplicatePolicy = override.DuplicatePolicy
	}
	return base
}

// parseYAML parses YAML data into a FileConfig without requiring an external
// dependency. It uses a simple line-by-line parser for the flat key: value
// format used by loza.yaml.
//
// This avoids adding a yaml dependency to the core module. Production callers
// should use LoadFromFile, which reads a loza.yaml file and invokes this parser.
func parseYAML(data []byte, fc *FileConfig) error {
	return parseSimpleYAML(string(data), fc)
}

// parseSimpleYAML parses a simple flat YAML file (key: value pairs only).
// This handles the loza.yaml format without requiring an external YAML library.
// It returns a descriptive error for malformed numeric and duration values so
// typos are not silently swallowed as zero values.
func parseSimpleYAML(content string, fc *FileConfig) error {
	lines := splitLines(content)
	for _, line := range lines {
		// Skip comments and empty lines
		trimmed := trimSpace(line)
		if trimmed == "" || trimmed[0] == '#' {
			continue
		}

		key, value, ok := splitKeyValue(trimmed)
		if !ok {
			continue
		}

		switch key {
		case "collector_url", "collector_endpoint":
			fc.CollectorURL = value
		case "service_name", "service":
			fc.ServiceName = value
		case "service_version", "version":
			fc.ServiceVersion = value
		case "environment":
			fc.Environment = value
		case "level", "log_level":
			if _, err := parseLevelStrict(value); err != nil {
				return invalidConfigValue(key, value)
			}
			fc.Level = value
		case "api_key":
			fc.APIKey = value
		case "tenant_id":
			fc.TenantID = value
		case "batch_size":
			n, err := parseInt(value)
			if err != nil {
				if errors.Is(err, errIntegerOverflow) {
					continue
				}
				return invalidConfigValue(key, value)
			}
			fc.BatchSize = n
		case "flush_interval":
			if err := validateDuration(key, value); err != nil {
				return err
			}
			fc.FlushInterval = value
		case "max_buffer_size":
			n, err := parseInt(value)
			if err != nil {
				if errors.Is(err, errIntegerOverflow) {
					continue
				}
				return invalidConfigValue(key, value)
			}
			fc.MaxBufferSize = n
		case "max_retries":
			n, err := parseInt(value)
			if err != nil {
				if errors.Is(err, errIntegerOverflow) {
					continue
				}
				return invalidConfigValue(key, value)
			}
			fc.MaxRetries = n
		case "max_backoff":
			if err := validateDuration(key, value); err != nil {
				return err
			}
			fc.MaxBackoff = value
		case "timeout":
			if err := validateDuration(key, value); err != nil {
				return err
			}
			fc.Timeout = value
		case "connection_timeout":
			if err := validateDuration(key, value); err != nil {
				return err
			}
			fc.ConnectionTimeout = value
		case "enable_compression":
			b := value == "true" || value == "yes" || value == "1"
			fc.EnableCompression = &b
		case "strict_mode":
			fc.StrictMode = value
		case "duplicate_policy":
			fc.DuplicatePolicy = value
		}
	}
	return nil
}

func splitLines(s string) []string {
	var lines []string
	start := 0
	for i := 0; i < len(s); i++ {
		if s[i] == '\n' {
			lines = append(lines, s[start:i])
			start = i + 1
		}
	}
	if start < len(s) {
		lines = append(lines, s[start:])
	}
	return lines
}

func trimSpace(s string) string {
	start := 0
	for start < len(s) && (s[start] == ' ' || s[start] == '\t' || s[start] == '\r') {
		start++
	}
	end := len(s)
	for end > start && (s[end-1] == ' ' || s[end-1] == '\t' || s[end-1] == '\r') {
		end--
	}
	return s[start:end]
}

func splitKeyValue(s string) (key, value string, ok bool) {
	for i := 0; i < len(s); i++ {
		if s[i] == ':' {
			key = trimSpace(s[:i])
			value = trimSpace(s[i+1:])
			// Strip inline comments only outside of quotes.
			value = trimSpace(stripInlineComment(value))
			// Strip surrounding quotes
			if len(value) >= 2 && ((value[0] == '"' && value[len(value)-1] == '"') ||
				(value[0] == '\'' && value[len(value)-1] == '\'')) {
				value = value[1 : len(value)-1]
			}
			return key, value, key != ""
		}
	}
	return "", "", false
}

// stripInlineComment removes a trailing inline comment from value. A '#'
// begins a comment only when it is outside a quoted section and is at the
// start of the value or preceded by whitespace. A '#' inside a quoted value
// (for example tenant_id: "team#1") is data and is preserved.
func stripInlineComment(value string) string {
	var quote byte
	for i := 0; i < len(value); i++ {
		c := value[i]
		if quote != 0 {
			if c == quote {
				quote = 0
			}
			continue
		}
		// A quote opens a quoted section only at the start of a token.
		if (c == '"' || c == '\'') && (i == 0 || value[i-1] == ' ' || value[i-1] == '\t') {
			quote = c
			continue
		}
		if c == '#' && (i == 0 || value[i-1] == ' ' || value[i-1] == '\t') {
			return value[:i]
		}
	}
	return value
}

func parseInt(s string) (int, error) {
	n := 0
	overflowed := false
	if len(s) == 0 {
		return 0, fmt.Errorf("empty string")
	}
	for _, c := range s {
		if c < '0' || c > '9' {
			return 0, fmt.Errorf("invalid integer: %q", s)
		}
		if overflowed {
			continue
		}
		digit := int(c - '0')
		// Reject values that would overflow int before accumulating, so long
		// digit strings return an error instead of wrapping to an arbitrary
		// (possibly negative) number.
		if n > (math.MaxInt-digit)/10 {
			overflowed = true
			continue
		}
		n = n*10 + digit
	}
	if overflowed {
		return 0, fmt.Errorf("%w: %q", errIntegerOverflow, s)
	}
	return n, nil
}

var errIntegerOverflow = errors.New("integer overflow")

// invalidConfigValue builds a descriptive error for a malformed config value,
// including the key and offending value so typos are actionable to the user.
func invalidConfigValue(key, value string) error {
	return fmt.Errorf("invalid value for %q: %q", key, value)
}

// validateDuration verifies that a duration-typed config value can be parsed
// by time.ParseDuration. An empty value is allowed so a field may be left unset;
// mergeFileConfig already treats an empty string as "not configured".
func validateDuration(key, value string) error {
	if value == "" {
		return nil
	}
	if _, err := time.ParseDuration(value); err != nil {
		return fmt.Errorf("invalid duration for %q: %q", key, value)
	}
	return nil
}

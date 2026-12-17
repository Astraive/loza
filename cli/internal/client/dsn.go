package client

import (
	"context"
	"fmt"
	"net"
	"net/http"
	"net/url"
	"strings"
	"sync"
)

const (
	DefaultCollectorSlug = "default"
	DefaultEnvironment   = "default"
)

// DSNParts holds the components parsed from a loza:// DSN.
type DSNParts struct {
	Endpoint  string
	Collector string
	Username  string
	Password  string
	Env       string
	Service   string
}

// ConnectionConfig describes inputs for resolving a canonical collector
// connection. Explicit fields take precedence over DSN, which takes precedence
// over Default* config values.
type ConnectionConfig struct {
	DSN                string
	Endpoint           string
	Collector          string
	APIKey             string
	Username           string
	Password           string
	Env                string
	Service            string
	DatabaseConnection string

	DefaultEndpoint  string
	DefaultCollector string
	DefaultEnv       string
	DefaultService   string
}

// ResolvedConnection is a validated, canonical collector connection.
type ResolvedConnection struct {
	Endpoint           string
	Collector          string
	APIKey             string
	Username           string
	Password           string
	Env                string
	Service            string
	DatabaseConnection string
}

// CollectorScope identifies the target collector, environment, optional
// service, and optional DSN credentials applied to collector data requests.
type CollectorScope struct {
	Collector string
	Env       string
	Service   string
	Username  string
	Password  string
}

var (
	collectorScopeMu sync.RWMutex
	collectorScope   = CollectorScope{
		Collector: DefaultCollectorSlug,
		Env:       DefaultEnvironment,
	}
)

// SetCollectorScope replaces the package-level default collector scope used by
// collector data requests when no per-context scope is attached.
func SetCollectorScope(scope CollectorScope) {
	scope = normalizeCollectorScope(scope)
	collectorScopeMu.Lock()
	collectorScope = scope
	collectorScopeMu.Unlock()
}

// GetCollectorScope returns the current package-level default collector scope.
func GetCollectorScope() CollectorScope {
	collectorScopeMu.RLock()
	defer collectorScopeMu.RUnlock()
	return normalizeCollectorScope(collectorScope)
}

type collectorScopeContextKey struct{}

// WithCollectorScope attaches a CollectorScope to ctx so collector client calls
// using ctx target that scope without mutating package-level state.
func WithCollectorScope(ctx context.Context, scope CollectorScope) context.Context {
	if ctx == nil {
		ctx = context.Background()
	}
	return context.WithValue(ctx, collectorScopeContextKey{}, normalizeCollectorScope(scope))
}

func scopeFromContext(ctx context.Context) CollectorScope {
	if ctx != nil {
		if scope, ok := ctx.Value(collectorScopeContextKey{}).(CollectorScope); ok {
			return normalizeCollectorScope(scope)
		}
	}
	return GetCollectorScope()
}

func normalizeCollectorScope(scope CollectorScope) CollectorScope {
	scope.Collector = strings.TrimSpace(scope.Collector)
	if scope.Collector == "" {
		scope.Collector = DefaultCollectorSlug
	}
	scope.Env = strings.TrimSpace(scope.Env)
	if scope.Env == "" {
		scope.Env = DefaultEnvironment
	}
	scope.Service = strings.TrimSpace(scope.Service)
	return scope
}

// ParseDSN parses a loza:// DSN matching the LQL 0.5.1 client contract in
// lql/clients/rust/src/lib.rs.
func ParseDSN(raw string) (DSNParts, error) {
	raw = strings.TrimSpace(raw)
	if !strings.HasPrefix(raw, "loza://") {
		return DSNParts{}, fmt.Errorf("invalid LQL connection configuration: invalid DSN")
	}
	normalized := "http://" + strings.TrimPrefix(raw, "loza://")
	parsed, err := url.Parse(normalized)
	if err != nil {
		return DSNParts{}, fmt.Errorf("invalid LQL connection configuration: invalid DSN")
	}
	host := parsed.Hostname()
	if host == "" {
		return DSNParts{}, fmt.Errorf("invalid LQL connection configuration: invalid DSN host")
	}
	collector := strings.TrimPrefix(parsed.Path, "/")
	if collector == "" || !ValidCollector(collector) {
		return DSNParts{}, fmt.Errorf("invalid LQL connection configuration: invalid DSN collector")
	}

	local := isLoopbackCLIHost(host)
	query := parsed.Query()
	tlsEnabled := !local
	if query.Has("tls") {
		tlsEnabled = query.Get("tls") == "true"
	}

	port := parsed.Port()
	if port == "" {
		switch {
		case local:
			port = "9308"
		case tlsEnabled:
			port = "443"
		default:
			port = "80"
		}
	}

	var username, password string
	if parsed.User != nil {
		username = parsed.User.Username()
		password, _ = parsed.User.Password()
	}
	if username != "" && password == "" && !strings.HasPrefix(username, "lz_pub_") {
		return DSNParts{}, fmt.Errorf("invalid LQL connection configuration: invalid DSN credentials")
	}

	scheme := "http"
	if tlsEnabled {
		scheme = "https"
	}
	env := query.Get("env")
	if env == "" {
		env = DefaultEnvironment
	}

	return DSNParts{
		Endpoint:  fmt.Sprintf("%s://%s", scheme, net.JoinHostPort(host, port)),
		Collector: collector,
		Username:  username,
		Password:  password,
		Env:       env,
		Service:   query.Get("service"),
	}, nil
}

// ValidCollector reports whether value is a valid collector slug matching
// lql/clients/rust/src/lib.rs (1-128 ASCII alphanumeric, '_', '-', starting
// with ASCII alphanumeric).
func ValidCollector(value string) bool {
	if len(value) == 0 || len(value) > 128 {
		return false
	}
	for i := 0; i < len(value); i++ {
		c := value[i]
		isAlphaNum := (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9')
		if i == 0 && !isAlphaNum {
			return false
		}
		if !isAlphaNum && c != '_' && c != '-' {
			return false
		}
	}
	return true
}

// ResolveConnection resolves a canonical collector connection with precedence:
// explicit flags > DSN > config defaults.
func ResolveConnection(cfg ConnectionConfig) (ResolvedConnection, error) {
	endpoint := strings.TrimSpace(cfg.Endpoint)
	collector := strings.TrimSpace(cfg.Collector)
	env := strings.TrimSpace(cfg.Env)
	service := strings.TrimSpace(cfg.Service)
	apiKey := strings.TrimSpace(cfg.APIKey)
	username := cfg.Username
	password := cfg.Password

	if rawDSN := strings.TrimSpace(cfg.DSN); rawDSN != "" {
		dsnParts, err := ParseDSN(rawDSN)
		if err != nil {
			return ResolvedConnection{}, err
		}
		if endpoint == "" {
			endpoint = dsnParts.Endpoint
		}
		if collector == "" {
			collector = dsnParts.Collector
		}
		if env == "" {
			env = dsnParts.Env
		}
		if service == "" {
			service = dsnParts.Service
		}
		if username == "" {
			username = dsnParts.Username
		}
		if password == "" {
			password = dsnParts.Password
		}
	}

	if endpoint == "" {
		endpoint = strings.TrimSpace(cfg.DefaultEndpoint)
	}
	if collector == "" {
		collector = strings.TrimSpace(cfg.DefaultCollector)
	}
	if collector == "" {
		collector = DefaultCollectorSlug
	}
	if env == "" {
		env = strings.TrimSpace(cfg.DefaultEnv)
	}
	if env == "" {
		env = DefaultEnvironment
	}
	if service == "" {
		service = strings.TrimSpace(cfg.DefaultService)
	}

	endpoint = strings.TrimRight(endpoint, "/")
	parsedURL, err := url.Parse(endpoint)
	if err != nil || (parsedURL.Scheme != "http" && parsedURL.Scheme != "https") || parsedURL.Hostname() == "" || parsedURL.User != nil {
		return ResolvedConnection{}, fmt.Errorf("invalid LQL connection configuration: endpoint must be an HTTP(S) URL without userinfo")
	}

	if !ValidCollector(collector) {
		return ResolvedConnection{}, fmt.Errorf("invalid LQL connection configuration: collector slug is required")
	}

	if username != "" && password == "" && !strings.HasPrefix(username, "lz_pub_") {
		return ResolvedConnection{}, fmt.Errorf("invalid LQL connection configuration: basic username requires a password")
	}

	hasCredentials := apiKey != "" || username != "" || password != ""
	if hasCredentials && parsedURL.Scheme == "http" && !isLoopbackCLIHost(parsedURL.Hostname()) {
		return ResolvedConnection{}, fmt.Errorf("invalid LQL connection configuration: authentication requires TLS for non-local endpoints")
	}

	return ResolvedConnection{
		Endpoint:           endpoint,
		Collector:          collector,
		APIKey:             apiKey,
		Username:           username,
		Password:           password,
		Env:                env,
		Service:            service,
		DatabaseConnection: strings.TrimSpace(cfg.DatabaseConnection),
	}, nil
}

// Scope returns the CollectorScope derived from this resolved connection.
func (c ResolvedConnection) Scope() CollectorScope {
	return CollectorScope{
		Collector: c.Collector,
		Env:       c.Env,
		Service:   c.Service,
		Username:  c.Username,
		Password:  c.Password,
	}
}

// buildScopedURL constructs a canonical /collectors/{collector}/... URL.
func buildScopedURL(baseURL, collector string, segments []string, query url.Values) string {
	collector = strings.TrimSpace(collector)
	if collector == "" {
		collector = DefaultCollectorSlug
	}
	fullSegments := make([]string, 0, len(segments)+2)
	fullSegments = append(fullSegments, "collectors", collector)
	fullSegments = append(fullSegments, segments...)
	return buildURL(baseURL, fullSegments, query)
}

// applyCollectorHeaders attaches canonical collector scope headers
// (X-Loza-Env and optional X-Loza-Service) plus authentication headers.
func applyCollectorHeaders(req *http.Request, scope CollectorScope, explicitAPIKey string) error {
	if req == nil || req.URL == nil {
		return nil
	}
	scope = normalizeCollectorScope(scope)
	if scope.Env != "" {
		req.Header.Set("X-Loza-Env", scope.Env)
	}
	if scope.Service != "" {
		req.Header.Set("X-Loza-Service", scope.Service)
	}
	return applyAuthWithScope(req, scope, explicitAPIKey)
}

func applyAuthWithScope(req *http.Request, scope CollectorScope, explicitAPIKey string) error {
	if req == nil || req.URL == nil {
		return nil
	}
	apiKey := strings.TrimSpace(explicitAPIKey)
	if apiKey == "" {
		apiKey = getConfiguredAPIKey(req.URL.Host)
	}
	hasBasic := scope.Username != ""
	if apiKey == "" && !hasBasic {
		return nil
	}
	if req.URL.Scheme == "http" && !isLoopbackCLIHost(req.URL.Hostname()) {
		return fmt.Errorf("refusing to send API key over plaintext HTTP to non-local host %q", req.URL.Hostname())
	}
	origin, ok := normalizeOrigin(req.URL.String())
	if !ok || !isAllowedOrigin(origin) {
		return nil
	}
	if apiKey != "" {
		req.Header.Set("Authorization", "Bearer "+apiKey)
	} else if hasBasic {
		req.SetBasicAuth(scope.Username, scope.Password)
	}
	return nil
}

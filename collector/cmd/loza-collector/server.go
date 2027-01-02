package main

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"math/rand"
	"net"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
	"reflect"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/astraive/loza/collector/internal/auth"
	"github.com/astraive/loza/collector/internal/database"
	collectorevent "github.com/astraive/loza/collector/internal/event"
	"github.com/astraive/loza/collector/internal/eventbus"
	"github.com/astraive/loza/collector/internal/fanout"
	processing "github.com/astraive/loza/collector/internal/processing"
	serverruntime "github.com/astraive/loza/collector/internal/server"
	"github.com/astraive/loza/collector/internal/sinks/duckdb"
	kafkasink "github.com/astraive/loza/collector/internal/sinks/kafka"
	storagepath "github.com/astraive/loza/collector/internal/storage"
	publichttp "github.com/astraive/loza/collector/server/http"
	"github.com/rs/zerolog/log"
	"golang.org/x/time/rate"
)

func runCollector(cfg collectorConfig) error {
	cfg = withOwnershipProjections(cfg)

	if cfg.devMode {
		encStatus := "DISABLED (plaintext)"
		if encryptionEnabled(cfg.storageEncryptionKey) {
			encStatus = "ENABLED"
		}
		fmt.Fprintf(os.Stderr, "\n"+
			"======================================================================\n"+
			"WARNING: LOZA COLLECTOR RUNNING IN DEV MODE (--dev)\n"+
			"  - Listen address:     %s\n"+
			"  - Authentication:     DISABLED\n"+
			"  - Storage encryption: %s\n"+
			"  - LQL compiler:       OPTIONAL (graceful degradation if unavailable)\n"+
			"DO NOT USE --dev IN PRODUCTION.\n"+
			"======================================================================\n\n",
			cfg.addr, encStatus,
		)
		logJSON("warn", "dev_mode_enabled", map[string]any{
			"addr":               cfg.addr,
			"auth_enabled":       cfg.authEnabled,
			"encryption_enabled": encryptionEnabled(cfg.storageEncryptionKey),
			"lql_optional":       cfg.lqlOptional,
		})
	}

	var (
		db                 *sql.DB
		err                error
		sink               collectorevent.Sink
		hybridQueueSink    collectorevent.Sink
		secondarySinks     []namedSink
		fallbackSink       *namedSink
		fanoutDBs          []*sql.DB
		schedulersStop     chan struct{}
		schedWG            sync.WaitGroup
		stopSchedulersOnce sync.Once
		shutdownCompleted  bool
		errCh              = make(chan error, 4)
		bus                eventbus.Bus
		namedConnections   map[string]database.Connection
		namedMetadata      map[string]database.Metadata
	)
	earlyCleanupTimeout := cfg.shutdownTimeout
	if earlyCleanupTimeout <= 0 {
		earlyCleanupTimeout = 5 * time.Second
	}
	stopSchedulers := func(ctx context.Context) error {
		if schedulersStop == nil {
			return nil
		}
		stopSchedulersOnce.Do(func() {
			close(schedulersStop)
		})
		return waitGroupWithContext(&schedWG, ctx)
	}

	// Validate trusted proxy CIDRs before opening any resources or registering
	// cleanup defers. An invalid CIDR must return an error rather than call
	// os.Exit so that all deferred cleanup in this function still executes.
	trustedCIDRs, err := parseTrustedCIDRs(cfg.trustedProxies)
	if err != nil {
		return err
	}

	if cfg.authEnabled && strings.TrimSpace(cfg.authServerSecret) == "" {
		return errors.New("auth.enabled requires a resolved auth.server_secret")
	}
	namedConnections, namedMetadata, err = openNamedDatabaseConnections(context.Background(), cfg)
	if err != nil {
		return err
	}
	defer func() {
		for _, connection := range namedConnections {
			_ = connection.Close(context.Background())
		}
	}()

	if cfg.reliabilityMode == "queue" {
		// Eventbus-based queue mode (pluggable: memory, redis, nats, kafka)
		busType := cfg.eventBusType
		if busType == "" {
			busType = "kafka" // backward compat: if no eventbus type, use kafka directly
		}

		if busType == "kafka" && len(cfg.eventBusKafkaBrokers) == 0 && len(cfg.kafkaBrokers) > 0 {
			// Backward compat: legacy kafka config with no eventbus config
			sink, err = kafkasink.New(kafkasink.Config{
				Brokers:           cfg.kafkaBrokers,
				Topic:             cfg.kafkaTopic,
				Acks:              cfg.kafkaAcks,
				RequestTimeout:    cfg.kafkaRequestTimeout,
				EnableIdempotence: cfg.kafkaIdempotence,
				MaxRetries:        cfg.kafkaMaxRetries,
				RetryBackoff:      cfg.kafkaRetryBackoff,
			})
			if err != nil {
				return fmt.Errorf("failed to create kafka sink: %w", err)
			}
			defer func() {
				if shutdownCompleted || sink == nil {
					return
				}
				cleanupCtx, cleanupCancel := context.WithTimeout(context.Background(), earlyCleanupTimeout)
				defer cleanupCancel()
				_ = sink.Close(cleanupCtx)
			}()
			logJSON("info", "kafka_sink_initialized", map[string]any{
				"brokers":     cfg.kafkaBrokers,
				"topic":       cfg.kafkaTopic,
				"reliability": "at-least-once (configure broker/producer for exactly-once)",
			})
		} else {
			// New eventbus path
			busCfg := cfg.buildEventBusConfig()
			bus, err = eventbus.New(context.Background(), busCfg)
			if err != nil {
				return fmt.Errorf("failed to create eventbus: %w", err)
			}
			defer func() {
				if shutdownCompleted || bus == nil {
					return
				}
				cleanupCtx, cleanupCancel := context.WithTimeout(context.Background(), earlyCleanupTimeout)
				defer cleanupCancel()
				_ = bus.Close(cleanupCtx)
			}()
			topic := busCfg.Topic
			if topic == "" {
				topic = "loza.events.raw"
			}
			sink = eventbus.NewSinkAdapter(bus, topic)
			logJSON("info", "eventbus_initialized", map[string]any{
				"type":        busType,
				"topic":       topic,
				"reliability": "at-least-once",
			})
		}
	} else {
		db, err = sql.Open(cfg.duckDBDriver, cfg.duckDBPath)
		if err != nil {
			return fmt.Errorf("failed to open duckdb: %w", err)
		}
		defer db.Close()
		db.SetMaxOpenConns(cfg.duckDBMaxOpenConns)
		db.SetMaxIdleConns(cfg.duckDBMaxIdleConns)

		if err := ensureSchema(db, cfg); err != nil {
			return fmt.Errorf("failed to initialize schema: %w", err)
		}

		if cfg.cortexSchemaEnabled {
			if err := ensureCortexSchema(db); err != nil {
				return fmt.Errorf("failed to initialize cortex schema: %w", err)
			}
		}

		sink, err = duckdb.New(buildDuckDBSinkConfig(db, cfg, cfg.duckDBTable, cfg.duckDBRawColumn, cfg.duckDBStoreRaw))
		if err != nil {
			return fmt.Errorf("failed to create duckdb sink: %w", err)
		}
		defer func() {
			if shutdownCompleted || sink == nil {
				return
			}
			cleanupCtx, cleanupCancel := context.WithTimeout(context.Background(), earlyCleanupTimeout)
			defer cleanupCancel()
			_ = sink.Close(cleanupCtx)
		}()
		if cfg.reliabilityMode == "hybrid" {
			hybridQueueSink, err = kafkasink.New(kafkasink.Config{
				Brokers:           cfg.kafkaBrokers,
				Topic:             cfg.kafkaTopic,
				Acks:              cfg.kafkaAcks,
				RequestTimeout:    cfg.kafkaRequestTimeout,
				EnableIdempotence: cfg.kafkaIdempotence,
				MaxRetries:        cfg.kafkaMaxRetries,
				RetryBackoff:      cfg.kafkaRetryBackoff,
			})
			if err != nil {
				return fmt.Errorf("failed to create hybrid kafka sink: %w", err)
			}
			defer func() {
				if shutdownCompleted || hybridQueueSink == nil {
					return
				}
				cleanupCtx, cleanupCancel := context.WithTimeout(context.Background(), earlyCleanupTimeout)
				defer cleanupCancel()
				_ = hybridQueueSink.Close(cleanupCtx)
			}()
		}
		secondarySinks, fallbackSink, fanoutDBs, err = createFanoutSinks(cfg)
		if err != nil {
			return err
		}
		defer func() {
			for _, fanoutDB := range fanoutDBs {
				_ = fanoutDB.Close()
			}
		}()
		defer func() {
			if shutdownCompleted {
				return
			}
			cleanupCtx, cleanupCancel := context.WithTimeout(context.Background(), earlyCleanupTimeout)
			defer cleanupCancel()
			for _, s := range fanout.SinksForShutdown(nil, secondarySinks, fallbackSink) {
				_ = s.Sink.Close(cleanupCtx)
			}
		}()

		schedulersStop = make(chan struct{})
		if cfg.duckDBCheckpointIntvl > 0 {
			schedWG.Add(1)
			go runPeriodicCheckpoint(db, cfg.duckDBCheckpointIntvl, schedulersStop, &schedWG)
		}
		if cfg.duckDBExportEnabled {
			schedWG.Add(1)
			go runPeriodicExport(db, cfg, schedulersStop, &schedWG)
		}
		defer func() {
			if shutdownCompleted {
				return
			}
			cleanupCtx, cleanupCancel := context.WithTimeout(context.Background(), earlyCleanupTimeout)
			defer cleanupCancel()
			_ = stopSchedulers(cleanupCtx)
		}()
	}

	rateLimiter := rate.NewLimiter(rate.Inf, 0)
	if cfg.rateLimitEnabled {
		rateLimiter = rate.NewLimiter(rate.Limit(cfg.rateLimitRPS), cfg.rateLimitBurst)
	}
	dedupeStore, err := newRedisDedupeStore(cfg)
	if err != nil {
		return fmt.Errorf("failed to initialize dedupe store: %w", err)
	}
	defer func() {
		if shutdownCompleted || dedupeStore == nil {
			return
		}
		_ = dedupeStore.Close()
	}()

	var queryConnection database.Connection
	if cfg.storageConnection != "" {
		queryConnection = namedConnections[cfg.storageConnection]
		if queryConnection == nil {
			return fmt.Errorf("storage.connection %q is not enabled", cfg.storageConnection)
		}
	} else if db != nil {
		queryConnection = &database.SQL{DB: db, Info: database.Metadata{
			Name: "primary", Backend: "duckdb", Path: cfg.duckDBPath,
			Table: cfg.duckDBTable, Enabled: true, Primary: true,
			Capabilities: []string{"query", "health", "write"},
		}}
	}
	state := &collectorState{
		cfg:                 cfg,
		startedAt:           time.Now(),
		ingestSink:          sink,
		hybridQueueSink:     hybridQueueSink,
		secondarySinks:      secondarySinks,
		fallbackSink:        fallbackSink,
		rateLimiter:         rateLimiter,
		rng:                 rand.New(rand.NewSource(time.Now().UnixNano())),
		dedupeCache:         processing.NewMemoryDedupeCache(processing.DefaultMaxDedupeEntries),
		dedupeStore:         dedupeStore,
		queryDB:             db,
		queryConnection:     queryConnection,
		databaseConnections: namedConnections,
		databaseMetadata:    namedMetadata,
		eventBus:            bus,
		trustedCIDRs:        trustedCIDRs,
	}
	if err := initializeAuthState(state); err != nil {
		return err
	}
	defer func() {
		if shutdownCompleted {
			return
		}
		if state.keyRateLimiter != nil {
			state.keyRateLimiter.Close()
		}
		if state.keyCache != nil {
			state.keyCache.Close()
		}
	}()
	if cfg.lqlEnabled {
		compiler, err := newLQLStdioCompiler(context.Background(), cfg)
		if err != nil {
			if cfg.devMode || cfg.lqlOptional {
				logJSON("warn", "lql_compiler_unavailable", map[string]any{
					"binary": cfg.lqlBinary,
					"error":  err.Error(),
					"hint":   fmt.Sprintf("LQL compiler unavailable; continuing with LQL disabled (POST /lql/query will return HTTP 503). Install the LQL compiler binary at %s or configure lql.binary to enable LQL.", cfg.lqlBinary),
				})
			} else {
				return fmt.Errorf("failed to initialize lql compiler: %w", err)
			}
		} else {
			state.lqlCompiler = compiler
			defer func() {
				if !shutdownCompleted {
					_ = compiler.Close(context.Background())
				}
			}()
		}
	}
	state.ready.Store(true)
	state.sinkHealthy.Store(true)
	state.spoolHealthy.Store(true)
	state.diskHealthy.Store(true)

	if err := state.ensureProcessor(); err != nil {
		return err
	}
	defer state.closeReliability()
	if err := state.initReliability(); err != nil {
		return err
	}
	if state.cortexBridge, err = newCortexBridgeClient(cfg, &state.metrics); err != nil {
		return fmt.Errorf("failed to initialize cortex bridge: %w", err)
	}
	defer func() {
		if !shutdownCompleted && state.cortexBridge != nil {
			_ = state.cortexBridge.Close()
		}
	}()

	state.initRetention()
	defer func() {
		if shutdownCompleted {
			return
		}
		cleanupCtx, cleanupCancel := context.WithTimeout(context.Background(), earlyCleanupTimeout)
		defer cleanupCancel()
		_ = state.stopRetention(cleanupCtx)
	}()

	mux := buildMux(state)
	muxWithCompression := withResponseCompression(mux)
	muxWithCORS := withCORS(cfg.serverConfig.HTTP, muxWithCompression)
	muxWithSecurity := withSecurityHeaders(muxWithCORS)

	server := &http.Server{
		Addr:              cfg.addr,
		Handler:           muxWithSecurity,
		ReadHeaderTimeout: cfg.readHeaderTimeout,
		ReadTimeout:       30 * time.Second,
		WriteTimeout:      30 * time.Second,
		IdleTimeout:       cfg.serverConfig.HTTP.IdleTimeout,
	}
	if err := configureHTTPServerTLS(server, cfg); err != nil {
		return err
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	auxServers := make([]serverruntime.Server, 0, 2)
	if cfg.serverConfig.GRPC.Enabled {
		grpcSrv := serverruntime.NewGRPCServer(cfg.serverConfig.GRPC, state)
		if cfg.authEnabled {
			grpcSrv.WithAuth(state.keyStore, state.keyCache, state.serverSecret)
			grpcSrv.WithAllowLocalDevKeys(cfg.authAllowLocalDevKeys)
			grpcSrv.WithTrustedProxies(trustedCIDRs)
			grpcSrv.WithDefaultCollector(cfg.authDefaultCollector)
			grpcSrv.WithCollectors(cfg.authCollectors)
		}
		auxServers = append(auxServers, grpcSrv)
	}
	if cfg.serverConfig.GraphQL.Enabled {
		graphqlSrv := serverruntime.NewGraphQLServer(cfg.serverConfig.GraphQL, state)
		if cfg.authEnabled {
			graphqlSrv.WithAuth(state.keyStore, state.keyCache, state.serverSecret)
			graphqlSrv.WithAllowLocalDevKeys(cfg.authAllowLocalDevKeys)
			graphqlSrv.WithTrustedProxies(trustedCIDRs)
		}
		auxServers = append(auxServers, graphqlSrv)
	}
	for _, srv := range auxServers {
		srv := srv
		go func() {
			if err := srv.Start(ctx); err != nil {
				select {
				case errCh <- fmt.Errorf("%s server: %w", srv.Name(), err):
				default:
				}
			}
		}()
	}

	go func() {
		var err error
		if cfg.serverConfig.HTTP.TLSEnabled {
			err = server.ListenAndServeTLS(cfg.serverConfig.HTTP.TLSCertFile, cfg.serverConfig.HTTP.TLSKeyFile)
		} else {
			err = server.ListenAndServe()
		}
		if err != nil && !errors.Is(err, http.ErrServerClosed) {
			select {
			case errCh <- fmt.Errorf("listen: %w", err):
			default:
			}
		}
	}()

	quit := make(chan os.Signal, 1)
	signal.Notify(quit, syscall.SIGINT, syscall.SIGTERM, syscall.SIGHUP)
	for {
		select {
		case startErr := <-errCh:
			shutdownCompleted = true
			shutdownCollector(server, auxServers, state, db, cfg, schedulersStop, &schedWG)
			return startErr
		case sig := <-quit:
			if sig == syscall.SIGHUP {
				if err := reloadCollectorState(state); err != nil {
					logJSON("error", "collector_reload_failed", map[string]any{"error": err.Error()})
				} else {
					logJSON("info", "collector_reload_complete", map[string]any{"config": state.config().configFile})
				}
				continue
			}
			shutdownCompleted = true
			shutdownCollector(server, auxServers, state, db, cfg, schedulersStop, &schedWG)
			return nil
		}
	}
}

// parseTrustedCIDRs parses the configured trusted proxy CIDRs once and reports
// an invalid entry as a normal error. Callers propagate it through their error
// returns instead of terminating the process with log.Fatal/os.Exit, so any
// deferred resource cleanup still runs.
func parseTrustedCIDRs(cidrs []string) ([]*net.IPNet, error) {
	if len(cidrs) == 0 {
		return nil, nil
	}
	parsed := make([]*net.IPNet, 0, len(cidrs))
	for _, cidr := range cidrs {
		_, ipNet, err := net.ParseCIDR(cidr)
		if err != nil {
			return nil, fmt.Errorf("invalid trusted_proxies CIDR %q: %w", cidr, err)
		}
		parsed = append(parsed, ipNet)
	}
	return parsed, nil
}

func shutdownCollector(server *http.Server, auxServers []serverruntime.Server, state *collectorState, db *sql.DB, cfg collectorConfig, schedulersStop chan struct{}, schedWG *sync.WaitGroup) {
	logJSON("info", "collector_shutdown_begin", nil)
	state.ready.Store(false)
	state.cancelIngest()

	ctx, cancel := context.WithTimeout(context.Background(), cfg.shutdownTimeout)
	defer cancel()

	if err := server.Shutdown(ctx); err != nil {
		logJSON("error", "collector_http_shutdown_failed", map[string]any{"error": err.Error()})
	}
	for _, srv := range auxServers {
		if err := srv.Stop(ctx); err != nil {
			logJSON("error", "collector_aux_shutdown_failed", map[string]any{"server": srv.Name(), "error": err.Error()})
		}
	}
	state.closeReliability()
	for _, sink := range state.sinksForShutdown() {
		if err := sink.Sink.Flush(ctx); err != nil {
			logJSON("error", "collector_sink_flush_failed", map[string]any{"sink": sink.Name, "error": err.Error()})
		}
		if err := sink.Sink.Close(ctx); err != nil {
			logJSON("error", "collector_sink_close_failed", map[string]any{"sink": sink.Name, "error": err.Error()})
		}
	}
	if state.dedupeStore != nil {
		if err := state.dedupeStore.Close(); err != nil {
			logJSON("error", "collector_dedupe_store_close_failed", map[string]any{"error": err.Error()})
		}
	}
	if state.keyRateLimiter != nil {
		state.keyRateLimiter.Close()
	}
	if state.keyCache != nil {
		state.keyCache.Close()
	}
	if state.cortexBridge != nil {
		if err := state.cortexBridge.Close(); err != nil {
			logJSON("error", "collector_cortex_bridge_close_failed", map[string]any{"error": err.Error()})
		}
	}
	if state.lqlCompiler != nil {
		if err := state.lqlCompiler.Close(ctx); err != nil {
			logJSON("error", "collector_lql_compiler_close_failed", map[string]any{"error": err.Error()})
		}
	}
	if schedulersStop != nil {
		select {
		case <-schedulersStop:
		default:
			close(schedulersStop)
		}
		if err := waitGroupWithContext(schedWG, ctx); err != nil {
			logJSON("error", "collector_schedulers_shutdown_timeout", map[string]any{"error": err.Error()})
		}
	}
	if err := state.stopRetention(ctx); err != nil {
		logJSON("error", "collector_retention_shutdown_timeout", map[string]any{"error": err.Error()})
	}
	if db != nil && cfg.duckDBCheckpointOnStop {
		if _, err := db.ExecContext(ctx, "CHECKPOINT"); err != nil {
			logJSON("error", "collector_duckdb_checkpoint_failed", map[string]any{"error": err.Error()})
		}
	}
	if state.eventBus != nil {
		_ = state.eventBus.Close(ctx)
	}
	logJSON("info", "collector_shutdown_complete", nil)
}

func waitGroupWithContext(wg *sync.WaitGroup, ctx context.Context) error {
	if wg == nil {
		return nil
	}
	done := make(chan struct{})
	go func() {
		wg.Wait()
		close(done)
	}()
	if ctx == nil {
		<-done
		return nil
	}
	select {
	case <-done:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// collectorStartupAuthPolicy captures the authentication and authorization
// settings that are wired into the HTTP mux, the auxiliary servers and the key
// store when the collector starts. The auth middleware and the per-collector
// authorization guard are built once in buildMux, and the gRPC/GraphQL servers
// get their auth interceptors at startup too. Applying a different auth policy
// on SIGHUP would leave those layers disagreeing: disabling auth would strip
// the AuthorizesCollector check while the authentication middleware stayed in
// place, and enabling it would add the check without any authentication. These
// settings therefore require a full restart, and hot reload must reject them.
type collectorStartupAuthPolicy struct {
	enabled           bool
	allowLocalDevKeys bool
	serverSecret      string
	cacheTTL          time.Duration
	negativeCacheTTL  time.Duration
	defaultCollector  string
	collectors        []string
	keys              []collectorAuthKey
	tokens            []collectorAuthToken
	grants            []collectorAuthGrant
	apiKeyHeader      string
	apiKey            string
	trustedProxies    []string
	identityMode      string
	jwtIssuer         string
	jwtAudience       []string
	jwtSubject        string
	mtlsAllowedCNs    []string
	mtlsAllowedDNS    []string
	mtlsAllowedEmails []string
}

func startupAuthPolicy(cfg collectorConfig) collectorStartupAuthPolicy {
	return collectorStartupAuthPolicy{
		enabled:           cfg.authEnabled,
		allowLocalDevKeys: cfg.authAllowLocalDevKeys,
		serverSecret:      cfg.authServerSecret,
		cacheTTL:          cfg.authCacheTTL,
		negativeCacheTTL:  cfg.authNegativeCacheTTL,
		defaultCollector:  cfg.authDefaultCollector,
		collectors:        cfg.authCollectors,
		keys:              cfg.authKeys,
		tokens:            cfg.authTokens,
		grants:            cfg.authGrants,
		apiKeyHeader:      cfg.apiKeyHeader,
		apiKey:            cfg.apiKey,
		trustedProxies:    cfg.trustedProxies,
		identityMode:      cfg.identityMode,
		jwtIssuer:         cfg.jwtIssuer,
		jwtAudience:       cfg.jwtAudience,
		jwtSubject:        cfg.jwtSubject,
		mtlsAllowedCNs:    cfg.mtlsAllowedCNs,
		mtlsAllowedDNS:    cfg.mtlsAllowedDNS,
		mtlsAllowedEmails: cfg.mtlsAllowedEmails,
	}
}

func reloadCollectorState(state *collectorState) error {
	// Take one consistent snapshot: the swap below must not observe a config
	// published by another reload halfway through building the next one.
	current := state.config()
	if len(current.configArgs) == 0 {
		return fmt.Errorf("collector reload requires original startup arguments")
	}
	next, err := loadCollectorConfigFromArgs(current.configArgs)
	if err != nil {
		return err
	}
	// Keep transport/storage topology stable during hot reload; only update mutable runtime policy.
	next.addr = current.addr
	next.serverConfig = current.serverConfig
	next.duckDBPath = current.duckDBPath
	next.duckDBDriver = current.duckDBDriver
	next.duckDBTable = current.duckDBTable
	next.duckDBRawColumn = current.duckDBRawColumn
	next.duckDBStoreRaw = current.duckDBStoreRaw
	next.errorTriageFile = current.errorTriageFile
	next.reliabilityMode = current.reliabilityMode
	next.spoolDir = current.spoolDir
	next.spoolFile = current.spoolFile
	next.queueDir = current.queueDir
	next.kafkaBrokers = append([]string(nil), current.kafkaBrokers...)
	next.kafkaTopic = current.kafkaTopic

	// Auth policy is fixed at startup. Reject a reload that would change it
	// instead of applying it partially: the request-time authorization guard
	// reads the config snapshot while the authentication middleware is already
	// wired into the mux. Leave the live config untouched so the running policy
	// stays consistent.
	if !reflect.DeepEqual(startupAuthPolicy(next), startupAuthPolicy(current)) {
		return errors.New("collector reload cannot change authentication or authorization settings; restart the collector to apply auth changes")
	}

	state.setConfig(next)
	if state.rateLimiter != nil {
		if next.rateLimitEnabled {
			state.rateLimiter.SetLimit(rate.Limit(next.rateLimitRPS))
			state.rateLimiter.SetBurst(next.rateLimitBurst)
		} else {
			state.rateLimiter.SetLimit(rate.Inf)
			state.rateLimiter.SetBurst(0)
		}
	}
	state.processorMu.Lock()
	if state.processor != nil {
		_ = state.processor.Close()
		state.processor = nil
	}
	state.processorMu.Unlock()
	return nil
}

func buildMux(state *collectorState) *http.ServeMux {
	tailWSHandler := serverruntime.NewTailWebSocketHandler(state.config().serverConfig.HTTP, state)

	var protector publichttp.RouteProtector
	var authMW func(http.Handler) http.Handler
	collectorProtector := func(next http.Handler, permission string, resolve publichttp.CollectorResolver, mode publichttp.CollectorRouteMode) http.Handler {
		guard := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			auth.PrepareWebSocketRequest(r)
			collector, ok := resolve(r)
			if !ok {
				http.NotFound(w, r)
				return
			}
			environment := strings.TrimSpace(r.Header.Get("X-Loza-Env"))
			// authEnabled is immutable for the lifetime of the mux: hot reload rejects
			// changes to the startup auth policy, so this stays in sync with authMW.
			if state.config().authEnabled {
				ac := auth.GetAuthContext(r.Context())
				if mode == publichttp.CanonicalCollectorRoute {
					if ac == nil || !ac.AuthorizesCollector(collector, environment, auth.Permission(permission)) {
						http.Error(w, "Forbidden", http.StatusForbidden)
						return
					}
				} else if ac != nil && len(ac.CollectorGrants) > 0 && !ac.AuthorizesCollector(collector, environment, auth.Permission(permission)) {
					http.Error(w, "Forbidden", http.StatusForbidden)
					return
				}
			}
			ctx := publichttp.WithAuthorizedCollector(r.Context(), collector, environment)
			next.ServeHTTP(w, r.WithContext(ctx))
		})
		if state.config().authEnabled && mode == publichttp.CanonicalCollectorRoute {
			protected := authMW(guard)
			return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				auth.PrepareWebSocketRequest(r)
				protected.ServeHTTP(w, r)
			})
		}
		return guard
	}
	if state.config().authEnabled {
		if state.keyStore == nil || state.keyCache == nil || len(state.serverSecret) == 0 {
			if err := initializeAuthState(state); err != nil {
				log.Fatal().Err(err).Msg("invalid collector authentication configuration")
			}
		}
		if state.wsTickets == nil {
			state.wsTickets = auth.NewWebSocketTicketStore(0)
		}
		authMW = auth.Middleware(state.keyStore, state.keyCache, state.serverSecret,
			auth.WithAllowLocalDevKeys(state.config().authAllowLocalDevKeys),
			auth.WithTrustedProxies(state.trustedCIDRs),
			auth.WithRateLimiter(state.keyRateLimiter),
			auth.WithWebSocketTicketStore(state.wsTickets, state.config().authDefaultCollector),
		)
		protector = func(next http.Handler, perm string) http.Handler {
			return authMW(auth.RequirePermission(next, auth.Permission(perm)))
		}
	}

	return publichttp.BuildMux(
		state.config().ingestPath,
		state.config().healthPath,
		state.config().readyPath,
		state.config().metricsPath,
		state.config().metricsPrometheus,
		state.metricsHandler(),
		tailWSHandler,
		state,
		protector,
		collectorProtector,
		state.config().authDefaultCollector,
	)
}

func initializeAuthState(state *collectorState) error {
	if !state.config().authEnabled {
		return nil
	}
	if strings.TrimSpace(state.config().authServerSecret) == "" {
		return errors.New("auth.enabled requires a resolved auth.server_secret")
	}
	if len(state.config().authKeys) == 0 && len(state.config().authTokens) == 0 && strings.TrimSpace(state.config().apiKey) == "" {
		return errors.New("auth.enabled requires at least one configured key, token, or auth.value")
	}
	if state.config().authCacheTTL <= 0 || state.config().authNegativeCacheTTL <= 0 {
		return errors.New("auth cache TTLs must be positive")
	}
	state.serverSecret = []byte(state.config().authServerSecret)
	state.keyStore = newMemoryKeyStoreFromConfig(state.cfg, state.serverSecret)
	state.keyCache = auth.NewMemoryKeyCache(state.config().authCacheTTL, state.config().authNegativeCacheTTL)
	state.keyRateLimiter = auth.NewKeyRateLimiter()
	state.wsTickets = auth.NewWebSocketTicketStore(0)
	return nil
}

// memoryKeyStore is a simple in-memory KeyStore for backward compatibility
// with the single-key auth config (auth.value / COLLECTOR_API_KEY).
type memoryKeyStore struct {
	mu   sync.RWMutex
	keys map[string]*auth.KeyRecord
}

func (s *memoryKeyStore) FindByKeyID(_ context.Context, keyID string) (*auth.KeyRecord, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	rec := s.keys[keyID]
	if rec == nil {
		return nil, nil
	}
	// Return a copy to prevent data races with concurrent RevokeKey mutations
	cp := *rec
	return &cp, nil
}

// CreateKey stores a new key record.
func (s *memoryKeyStore) CreateKey(rec *auth.KeyRecord) error {
	if rec == nil || rec.KeyID == "" {
		return fmt.Errorf("invalid key record")
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.keys[rec.KeyID] = rec
	return nil
}

// RevokeKey marks a key as revoked by setting RevokedAt to the current time.
func (s *memoryKeyStore) RevokeKey(keyID string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	rec, ok := s.keys[keyID]
	if !ok {
		return fmt.Errorf("key %q not found", keyID)
	}
	now := time.Now()
	rec.RevokedAt = &now
	return nil
}
func newMemoryKeyStoreFromConfig(cfg collectorConfig, serverSecret []byte) *memoryKeyStore {
	store := &memoryKeyStore{keys: make(map[string]*auth.KeyRecord, len(cfg.authKeys)+len(cfg.authGrants)+len(cfg.authTokens)+1)}
	for _, key := range cfg.authKeys {
		var collectorGrants []auth.CollectorGrant
		if key.collector != "" {
			permissions := make(map[auth.Permission]bool, len(key.permissions))
			for _, permission := range key.permissions {
				permissions[permission] = true
			}
			collectorGrants = []auth.CollectorGrant{{
				Collector:    key.collector,
				Environments: append([]string(nil), key.allowedEnvs...),
				Permissions:  permissions,
			}}
		}
		store.keys[key.keyID] = &auth.KeyRecord{
			ID:                   key.name,
			KeyID:                key.keyID,
			SecretHash:           auth.HashSecret(key.secret, serverSecret),
			Kind:                 key.kind,
			Mode:                 key.mode,
			Roles:                append([]auth.Role(nil), key.roles...),
			CollectorGrants:      collectorGrants,
			AllowedEnvs:          append([]string(nil), key.allowedEnvs...),
			AllowedServices:      append([]string(nil), key.allowedServices...),
			AllowedOrigins:       append([]string(nil), key.allowedOrigins...),
			AllowedIPs:           append([]string(nil), key.allowedIPs...),
			MaxPayloadBytes:      key.maxPayloadBytes,
			MaxRequestsPerMinute: key.maxRequestsPerMinute,
			MaxEventsPerMinute:   key.maxEventsPerMinute,
		}
		if store.keys[key.keyID].ID == "" {
			store.keys[key.keyID].ID = key.keyID
		}
	}
	for _, grant := range cfg.authGrants {
		permissions := make(map[auth.Permission]bool, len(grant.permissions))
		for _, permission := range grant.permissions {
			permissions[permission] = true
		}
		store.keys[grant.keyID] = &auth.KeyRecord{
			ID:         grant.name,
			KeyID:      grant.keyID,
			SecretHash: auth.HashSecret(grant.secret, serverSecret),
			Kind:       grant.kind,
			CollectorGrants: []auth.CollectorGrant{{
				Collector:    grant.collector,
				Environments: append([]string(nil), grant.allowedEnvs...),
				Permissions:  permissions,
			}},
			AllowedEnvs:          append([]string(nil), grant.allowedEnvs...),
			AllowedServices:      append([]string(nil), grant.allowedServices...),
			AllowedOrigins:       append([]string(nil), grant.allowedOrigins...),
			AllowedIPs:           append([]string(nil), grant.allowedIPs...),
			MaxPayloadBytes:      grant.maxPayloadBytes,
			MaxRequestsPerMinute: grant.maxRequestsPerMinute,
			MaxEventsPerMinute:   grant.maxEventsPerMinute,
		}
		if store.keys[grant.keyID].ID == "" {
			store.keys[grant.keyID].ID = grant.keyID
		}
	}
	for _, token := range cfg.authTokens {
		tokenID := auth.TokenLookupID(token.token, serverSecret)
		permissions := make(map[auth.Permission]bool, len(token.permissions))
		for _, permission := range token.permissions {
			permissions[permission] = true
		}
		var collectorGrants []auth.CollectorGrant
		if token.collector != "" {
			collectorGrants = []auth.CollectorGrant{{
				Collector:    token.collector,
				Environments: append([]string(nil), token.allowedEnvs...),
				Permissions:  permissions,
			}}
		}
		store.keys[tokenID] = &auth.KeyRecord{
			ID:                   token.name,
			KeyID:                tokenID,
			SecretHash:           auth.HashSecret(token.token, serverSecret),
			Kind:                 auth.KeyKindToken,
			Mode:                 token.mode,
			Roles:                append([]auth.Role(nil), token.roles...),
			CollectorGrants:      collectorGrants,
			AllowedEnvs:          append([]string(nil), token.allowedEnvs...),
			AllowedServices:      append([]string(nil), token.allowedServices...),
			AllowedOrigins:       append([]string(nil), token.allowedOrigins...),
			AllowedIPs:           append([]string(nil), token.allowedIPs...),
			MaxPayloadBytes:      token.maxPayloadBytes,
			MaxRequestsPerMinute: token.maxRequestsPerMinute,
			MaxEventsPerMinute:   token.maxEventsPerMinute,
		}
		if store.keys[tokenID].ID == "" {
			store.keys[tokenID].ID = tokenID
		}
	}

	if strings.TrimSpace(cfg.apiKey) == "" {
		return store
	}
	parsed, err := auth.ParseKey(cfg.apiKey)
	if err != nil {
		return store
	}
	if _, configured := store.keys[parsed.KeyID]; configured {
		return store
	}
	store.keys[parsed.KeyID] = &auth.KeyRecord{
		ID:                   parsed.KeyID,
		KeyID:                parsed.KeyID,
		SecretHash:           auth.HashSecret(parsed.Secret, serverSecret),
		Kind:                 parsed.Kind,
		Roles:                []auth.Role{auth.RoleIngestServer},
		MaxPayloadBytes:      int(cfg.maxBodyBytes),
		MaxRequestsPerMinute: int(cfg.rateLimitRPS) * 60,
		MaxEventsPerMinute:   int(cfg.rateLimitRPS) * 600,
	}
	return store
}

func withOwnershipProjections(cfg collectorConfig) collectorConfig {
	schema := make(map[string]string, len(cfg.duckDBSchema)+2)
	for column, path := range cfg.duckDBSchema {
		schema[column] = path
	}
	schema[collectorOwnershipColumn] = collectorOwnershipColumn
	schema[environmentOwnershipColumn] = environmentOwnershipColumn
	cfg.duckDBSchema = schema

	columnTypes := make(map[string]string, len(cfg.duckDBColumnTypes)+2)
	for path, typ := range cfg.duckDBColumnTypes {
		columnTypes[path] = typ
	}
	columnTypes[collectorOwnershipColumn] = "TEXT"
	columnTypes[environmentOwnershipColumn] = "TEXT"
	cfg.duckDBColumnTypes = columnTypes

	return cfg
}

func buildDuckDBSinkConfig(db *sql.DB, cfg collectorConfig, table, rawColumn string, storeRaw bool) duckdb.Config {
	return duckdb.Config{
		DB:              db,
		Driver:          cfg.duckDBDriver,
		Table:           table,
		StoreRaw:        storeRaw,
		RawColumn:       rawColumn,
		Schema:          cfg.duckDBSchema,
		BatchSize:       cfg.duckDBBatchSize,
		FlushInterval:   cfg.duckDBFlushInterval,
		WriterLoop:      cfg.duckDBWriterLoop,
		WriterQueueSize: cfg.duckDBWriterQueueSize,
		UseAppender:     cfg.duckDBUseAppender,
		WriteTimeout:    cfg.duckDBWriteTimeout,
		RetryAttempts:   cfg.duckDBRetryAttempts,
		RetryBackoff:    cfg.duckDBRetryBackoff,
		EncryptRaw:      encryptionEnabled(cfg.storageEncryptionKey),
		EncryptKey:      cfg.storageEncryptionKey,
	}
}

func ensureSchema(db *sql.DB, cfg collectorConfig) error {
	return ensureSchemaContext(context.Background(), db, cfg)
}

var baselineEventIndexColumns = []string{"timestamp", "service", "event_id", "user_id"}

// ensureSchemaContext initializes the DuckDB schema while honoring ctx. All
// database calls use the context-aware database/sql methods so a slow or
// locked database cannot block startup beyond the caller's deadline.
func ensureSchemaContext(ctx context.Context, db *sql.DB, cfg collectorConfig) error {
	cfg = withOwnershipProjections(cfg)
	sortedCols := duckdb.SortedSchemaColumns(cfg.duckDBSchema)
	columns := make([]string, 0, len(sortedCols)+1)
	for _, col := range sortedCols {
		path := cfg.duckDBSchema[col]
		colIdent, err := quoteSQLIdent(col)
		if err != nil {
			return err
		}
		if typ, ok := cfg.duckDBColumnTypes[path]; ok {
			columns = append(columns, fmt.Sprintf("%s %s", colIdent, typ))
		} else {
			columns = append(columns, fmt.Sprintf("%s TEXT", colIdent))
		}
	}
	if cfg.duckDBStoreRaw {
		rawIdent, err := quoteSQLIdent(cfg.duckDBRawColumn)
		if err != nil {
			return err
		}
		columns = append(columns, fmt.Sprintf("%s TEXT", rawIdent))
	}
	tableIdent, err := quoteSQLIdent(cfg.duckDBTable)
	if err != nil {
		return err
	}
	query := fmt.Sprintf("CREATE TABLE IF NOT EXISTS %s (%s)", tableIdent, strings.Join(columns, ", "))
	if _, err := db.ExecContext(ctx, query); err != nil {
		return err
	}

	// Auto-migrate: add any missing blueprint columns via ALTER TABLE
	if err := autoMigrateBlueprintColumnsContext(ctx, db, cfg); err != nil {
		return err
	}

	tablePrefix := strings.ReplaceAll(strings.TrimSpace(cfg.duckDBTable), ".", "_")
	for _, col := range baselineEventIndexColumns {
		if _, ok := cfg.duckDBSchema[col]; !ok {
			continue
		}
		idxIdent, err := quoteSQLIdent("idx_" + tablePrefix + "_" + col)
		if err != nil {
			return err
		}
		colIdent, err := quoteSQLIdent(col)
		if err != nil {
			return err
		}
		idxQuery := fmt.Sprintf("CREATE INDEX IF NOT EXISTS %s ON %s (%s)", idxIdent, tableIdent, colIdent)
		if _, err := db.ExecContext(ctx, idxQuery); err != nil {
			return err
		}
	}

	return nil
}

func autoMigrateBlueprintColumnsContext(ctx context.Context, db *sql.DB, cfg collectorConfig) error {
	rows, err := db.QueryContext(ctx, "SELECT column_name FROM information_schema.columns WHERE table_name = ?", cfg.duckDBTable)
	if err != nil {
		return err
	}
	defer rows.Close()

	existing := map[string]bool{}
	for rows.Next() {
		var col string
		if err := rows.Scan(&col); err != nil {
			return err
		}
		existing[col] = true
	}

	tableIdent, err := quoteSQLIdent(cfg.duckDBTable)
	if err != nil {
		return err
	}
	for _, col := range duckdb.SortedSchemaColumns(cfg.duckDBSchema) {
		path := cfg.duckDBSchema[col]
		if existing[col] {
			continue
		}
		colIdent, err := quoteSQLIdent(col)
		if err != nil {
			return err
		}
		typ := "TEXT"
		if t, ok := cfg.duckDBColumnTypes[path]; ok {
			typ = t
		}
		query := fmt.Sprintf("ALTER TABLE %s ADD COLUMN IF NOT EXISTS %s %s", tableIdent, colIdent, typ)
		if _, err := db.ExecContext(ctx, query); err != nil {
			return err
		}
	}
	return nil
}

func ensureCortexSchema(db *sql.DB) error {
	tables := []string{
		// Graph nodes
		`CREATE TABLE IF NOT EXISTS graph_nodes (
			id TEXT PRIMARY KEY,
			type TEXT NOT NULL,
			label TEXT NOT NULL,
			attributes JSON,
			created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
			updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
		)`,
		// Graph edges
		`CREATE TABLE IF NOT EXISTS graph_edges (
			id TEXT PRIMARY KEY,
			from_node_id TEXT NOT NULL,
			to_node_id TEXT NOT NULL,
			type TEXT NOT NULL,
			weight DOUBLE DEFAULT 1.0,
			attributes JSON,
			created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
		)`,
		// Incidents
		`CREATE TABLE IF NOT EXISTS incidents (
			id TEXT PRIMARY KEY,
			timestamp TIMESTAMP NOT NULL,
			signature_id TEXT,
			status TEXT NOT NULL,
			severity TEXT NOT NULL,
			primary_service TEXT NOT NULL,
			affected_services JSON,
			created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
			resolved_at TIMESTAMP
		)`,
		// Incident signatures (ALL 17 columns - fix schema drift)
		`CREATE TABLE IF NOT EXISTS incident_signatures (
			signature_id TEXT PRIMARY KEY,
			shape TEXT NOT NULL,
			service_roles JSON,
			symptoms JSON,
			temporal_pattern JSON,
			remediation JSON,
			feature_vector JSON,
			feature_weights JSON,
			occurrence_count INTEGER DEFAULT 0,
			avg_resolution_time_seconds BIGINT DEFAULT 0,
			version INTEGER DEFAULT 1,
			parent_signature_id TEXT,
			decay_factor DOUBLE DEFAULT 1.0,
			last_matched_at TIMESTAMP,
			behavioral_hash TEXT,
			embedding FLOAT[768],
			created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
			updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
		)`,
		// Remediations
		`CREATE TABLE IF NOT EXISTS remediations (
			remediation_id TEXT PRIMARY KEY,
			incident_id TEXT NOT NULL,
			signature_id TEXT,
			action TEXT NOT NULL,
			timestamp TIMESTAMP NOT NULL,
			operator TEXT,
			attributes JSON
		)`,
		// Remediation feedback (HTTP-style outcome codes)
		`CREATE TABLE IF NOT EXISTS remediation_feedback (
			feedback_id TEXT PRIMARY KEY,
			remediation_id TEXT NOT NULL,
			incident_id TEXT NOT NULL,
			outcome_code INTEGER NOT NULL,
			outcome_category TEXT NOT NULL,
			time_to_resolve_seconds BIGINT,
			timestamp TIMESTAMP NOT NULL,
			notes TEXT
		)`,
		// Topology aliases
		`CREATE TABLE IF NOT EXISTS topology_aliases (
			id TEXT PRIMARY KEY,
			alias TEXT NOT NULL,
			canonical TEXT NOT NULL,
			valid_from TIMESTAMP NOT NULL,
			valid_to TIMESTAMP,
			created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
		)`,
	}

	for _, ddl := range tables {
		if _, err := db.Exec(ddl); err != nil {
			return fmt.Errorf("create cortex table: %w", err)
		}
	}

	// Indexes
	indexes := []string{
		"CREATE INDEX IF NOT EXISTS idx_graph_nodes_type ON graph_nodes(type)",
		"CREATE INDEX IF NOT EXISTS idx_graph_edges_from ON graph_edges(from_node_id)",
		"CREATE INDEX IF NOT EXISTS idx_graph_edges_to ON graph_edges(to_node_id)",
		"CREATE INDEX IF NOT EXISTS idx_graph_edges_type ON graph_edges(type)",
		"CREATE INDEX IF NOT EXISTS idx_graph_edges_from_type ON graph_edges(from_node_id, type)",
		"CREATE INDEX IF NOT EXISTS idx_incidents_ts ON incidents(timestamp)",
		"CREATE INDEX IF NOT EXISTS idx_incidents_svc ON incidents(primary_service)",
		"CREATE INDEX IF NOT EXISTS idx_incidents_sig ON incidents(signature_id)",
		"CREATE INDEX IF NOT EXISTS idx_signatures_hash ON incident_signatures(behavioral_hash)",
		"CREATE INDEX IF NOT EXISTS idx_topology_alias ON topology_aliases(alias)",
		"CREATE INDEX IF NOT EXISTS idx_topology_canonical ON topology_aliases(canonical)",
	}
	for _, idx := range indexes {
		if _, err := db.Exec(idx); err != nil {
			return fmt.Errorf("create cortex index: %w", err)
		}
	}

	return nil
}

func runPeriodicCheckpoint(db *sql.DB, interval time.Duration, stop <-chan struct{}, wg *sync.WaitGroup) {
	defer wg.Done()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go func() {
		select {
		case <-stop:
			cancel()
		case <-ctx.Done():
		}
	}()
	t := time.NewTicker(interval)
	defer t.Stop()
	for {
		select {
		case <-stop:
			return
		case <-t.C:
			if _, err := db.ExecContext(ctx, "CHECKPOINT"); err != nil {
				logJSON("error", "collector_duckdb_periodic_checkpoint_failed", map[string]any{"error": err.Error()})
			}
		}
	}
}

func runPeriodicExport(db *sql.DB, cfg collectorConfig, stop <-chan struct{}, wg *sync.WaitGroup) {
	defer wg.Done()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go func() {
		select {
		case <-stop:
			cancel()
		case <-ctx.Done():
		}
	}()
	t := time.NewTicker(cfg.duckDBExportInterval)
	defer t.Stop()
	for {
		select {
		case <-stop:
			return
		case <-t.C:
			if err := exportDuckDBParquetContext(ctx, db, cfg); err != nil {
				logJSON("error", "collector_duckdb_export_failed", map[string]any{"error": err.Error()})
			}
		}
	}
}

func exportDuckDBParquet(db *sql.DB, cfg collectorConfig) error {
	return exportDuckDBParquetContext(context.Background(), db, cfg)
}

func exportDuckDBParquetContext(ctx context.Context, db *sql.DB, cfg collectorConfig) error {
	if err := os.MkdirAll(cfg.duckDBExportPath, 0o755); err != nil {
		return err
	}
	target := storagepath.LocalParquetExportPath(cfg.duckDBExportPath, cfg.duckDBTable, time.Now().UTC())
	if err := os.MkdirAll(filepath.Dir(target), 0o755); err != nil {
		return err
	}
	tableIdent, err := quoteSQLIdent(cfg.duckDBTable)
	if err != nil {
		return err
	}
	query := fmt.Sprintf("COPY %s TO %s (FORMAT PARQUET)", tableIdent, quoteSQLString(strings.ReplaceAll(target, "\\", "/")))
	_, execErr := db.ExecContext(ctx, query)
	return execErr
}

func quoteSQLIdent(ident string) (string, error) {
	ident = strings.TrimSpace(ident)
	if ident == "" {
		return "", fmt.Errorf("sql identifier cannot be empty")
	}
	if !configIdentPattern.MatchString(ident) {
		return "", fmt.Errorf("invalid sql identifier %q", ident)
	}
	return `"` + strings.ReplaceAll(ident, `"`, `""`) + `"`, nil
}

func quoteSQLString(value string) string {
	return "'" + strings.ReplaceAll(value, "'", "''") + "'"
}

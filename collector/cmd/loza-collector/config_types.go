package main

import (
	"context"
	"database/sql"
	"math/rand"
	"net"
	"net/http"
	"os"
	"sync"
	"sync/atomic"
	"time"

	"github.com/astraive/loza/collector/internal/auth"
	collectorconfig "github.com/astraive/loza/collector/internal/config"
	"github.com/astraive/loza/collector/internal/database"
	collectorevent "github.com/astraive/loza/collector/internal/event"
	"github.com/astraive/loza/collector/internal/eventbus"
	"github.com/astraive/loza/collector/internal/fanout"
	"github.com/astraive/loza/collector/internal/ingest"
	processing "github.com/astraive/loza/collector/internal/processing"
	serverconfig "github.com/astraive/loza/collector/internal/server"
	"golang.org/x/time/rate"
)

type serverConfig struct {
	HTTP    serverconfig.HTTPConfig
	GRPC    serverconfig.GRPCConfig
	GraphQL serverconfig.GraphQLConfig
}

type collectorAuthKey struct {
	name                 string
	keyID                string
	secret               string
	kind                 auth.KeyKind
	mode                 auth.AccessMode
	roles                []auth.Role
	collector            string
	permissions          []auth.Permission
	allowedEnvs          []string
	allowedServices      []string
	allowedOrigins       []string
	allowedIPs           []string
	maxPayloadBytes      int
	maxRequestsPerMinute int
	maxEventsPerMinute   int
}

// collectorAuthGrant is the resolved runtime representation of a
// collector-bound Basic credential.
type collectorAuthGrant struct {
	name                 string
	collector            string
	keyID                string
	secret               string
	kind                 auth.KeyKind
	permissions          []auth.Permission
	allowedEnvs          []string
	allowedServices      []string
	allowedOrigins       []string
	allowedIPs           []string
	maxPayloadBytes      int
	maxRequestsPerMinute int
	maxEventsPerMinute   int
}

type collectorAuthToken struct {
	name                 string
	token                string
	mode                 auth.AccessMode
	roles                []auth.Role
	collector            string
	permissions          []auth.Permission
	allowedEnvs          []string
	allowedServices      []string
	allowedOrigins       []string
	allowedIPs           []string
	maxPayloadBytes      int
	maxRequestsPerMinute int
	maxEventsPerMinute   int
}

type databaseConnectionConfig struct {
	name              string
	backend           string
	enabled           bool
	path              string
	driver            string
	host              string
	port              int
	hosts             []string
	database          string
	username          string
	password          string
	sslMode           string
	tls               bool
	table             string
	rawColumn         string
	storeRaw          bool
	schema            map[string]string
	columnTypes       map[string]string
	connectionTimeout time.Duration
	queryTimeout      time.Duration
}

type collectorConfig struct {
	configFile                     string
	configArgs                     []string
	devMode                        bool
	readHeaderTimeout              time.Duration
	addr                           string
	shutdownTimeout                time.Duration
	maxBodyBytes                   int64
	maxEventsPerRequest            int
	serverConfig                   serverConfig
	authEnabled                    bool
	authAllowLocalDevKeys          bool
	authServerSecret               string
	authCacheTTL                   time.Duration
	authNegativeCacheTTL           time.Duration
	authKeys                       []collectorAuthKey
	authTokens                     []collectorAuthToken
	authDefaultCollector           string
	authCollectors                 []string
	authGrants                     []collectorAuthGrant
	apiKeyHeader                   string
	apiKey                         string
	duckDBPath                     string
	duckDBDriver                   string
	duckDBTable                    string
	lqlEnabled                     bool
	lqlOptional                    bool
	lqlBinary                      string
	lqlExpectedProtocol            int
	lqlExpectedCompiler            string
	lqlExpectedLanguage            string
	lqlStartupTimeout              time.Duration
	lqlCompileTimeout              time.Duration
	lqlMaxConcurrent               int
	duckDBRawColumn                string
	duckDBStoreRaw                 bool
	duckDBCheckpointOnStop         bool
	duckDBMaxOpenConns             int
	readyPath                      string
	duckDBMaxIdleConns             int
	duckDBBatchSize                int
	duckDBFlushInterval            time.Duration
	duckDBWriterLoop               bool
	duckDBWriterQueueSize          int
	duckDBUseAppender              bool
	duckDBWriteTimeout             time.Duration
	duckDBRetryAttempts            int
	duckDBRetryBackoff             time.Duration
	duckDBCheckpointIntvl          time.Duration
	duckDBExportEnabled            bool
	duckDBExportFormat             string
	duckDBExportInterval           time.Duration
	duckDBExportPath               string
	duckDBSchema                   map[string]string
	duckDBColumnTypes              map[string]string
	ingestPath                     string
	healthPath                     string
	metricsPath                    string
	storagePrimary                 string
	storageConnection              string
	storageEncryptionKey           string
	errorTriageFile                string
	databaseConnections            []databaseConnectionConfig
	rateLimitEnabled               bool
	rateLimitRPS                   float64
	rateLimitBurst                 int
	loggingLevel                   string
	loggingFormat                  string
	metricsPrometheus              bool
	reliabilityMode                string
	spoolDir                       string
	spoolFile                      string
	maxSpoolBytes                  int64
	spoolFsync                     bool
	deliveryQueueSize              int
	maxInflightRequests            int
	maxInflightEvents              int
	maxQueueBytes                  int64
	maxEventBytes                  int64
	maxAttrCount                   int
	maxAttrDepth                   int
	maxStringLength                int
	mtlsAllowedCNs                 []string
	mtlsAllowedDNS                 []string
	mtlsAllowedEmails              []string
	allowedOrigins                 []string
	trustedProxies                 []string
	identityMode                   string
	jwtIssuer                      string
	jwtAudience                    []string
	jwtSubject                     string
	authIdentityWins               bool
	allowPayloadIdentity           bool
	boundServiceName               string
	boundServiceVersion            string
	boundEnvironment               string
	boundRegion                    string
	boundTenantID                  string
	boundWorkspaceID               string
	boundOrganizationID            string
	privacyMode                    string
	collectorRedaction             bool
	emergencyRedaction             bool
	privacyAllowlist               []string
	privacyBlocklist               []string
	privacyBlocklistSet            map[string]struct{}
	secretScan                     bool
	rightToDeleteEnabled           bool
	receiverRegistry               []string
	processorRegistry              []string
	exporterRegistry               []string
	extensionRegistry              []string
	queueDir                       string
	queueBatchSize                 int
	queueBatchTimeout              time.Duration
	queueFlushInterval             time.Duration
	queueCircuitThreshold          int
	queueCircuitTimeout            time.Duration
	retryEnabled                   bool
	retryMaxAttempts               int
	retryInitialBackoff            time.Duration
	retryMaxBackoff                time.Duration
	retryJitter                    bool
	dlqEnabled                     bool
	dlqPath                        string
	fanoutOutputs                  []fanout.Output
	deliveryPolicy                 string
	fallbackEnabled                bool
	fallbackOnPrimaryFail          bool
	fallbackOnSecondaryFail        bool
	fallbackOnPolicyFail           bool
	dlqOnPrimaryFail               bool
	dlqOnSecondaryFail             bool
	dlqOnFallbackFail              bool
	dlqOnPolicyFail                bool
	dedupeEnabled                  bool
	dedupeKey                      string
	dedupeWindow                   time.Duration
	dedupeBackend                  string
	dedupeRedisAddr                string
	dedupeRedisPassword            string
	dedupeRedisDB                  int
	dedupeRedisPrefix              string
	kafkaBrokers                   []string
	kafkaTopic                     string
	kafkaAcks                      string
	kafkaRequestTimeout            time.Duration
	kafkaIdempotence               bool
	kafkaMaxRetries                int
	kafkaRetryBackoff              time.Duration
	workerConsumerGroup            string
	workerPollTimeout              time.Duration
	schemaMode                     string
	schemaSchemaVersion            string
	schemaEventVersion             string
	schemaQuarantinePath           string
	schemaRegistryFile             string
	schemaRegistry                 []collectorconfig.SchemaRegistryEntry
	retentionEnabled               bool
	retentionDays                  int
	retentionMaxSize               int64
	cortexBridgeEnabled            bool
	cortexBridgeMode               string
	cortexBridgeEndpoint           string
	cortexBridgeInsecure           bool
	cortexBridgeTimeout            time.Duration
	cortexBridgeBatchSize          int
	cortexBridgeFlushIntvl         time.Duration
	cortexBridgeQueueSize          int
	cortexBridgeHeader             string
	cortexBridgeAPIKey             string
	cortexSchemaEnabled            bool
	eventBusType                   string
	eventBusTopic                  string
	eventBusDLQTopic               string
	eventBusConsumerGroup          string
	eventBusMemoryBuffer           int
	eventBusRedisAddr              string
	eventBusRedisPassword          string
	eventBusRedisDB                int
	eventBusRedisStream            string
	eventBusRedisGroup             string
	eventBusRedisMaxLen            int64
	eventBusRedisFetchCount        int64
	eventBusRedisPendingClaimCount int64
	eventBusNATSURL                string
	eventBusNATSStream             string
	eventBusNATSSubject            string
	eventBusNATSDurable            string
	eventBusNATSPullMaxMessages    int
	eventBusKafkaBrokers           []string
	eventBusKafkaTopic             string
	eventBusKafkaGroup             string
	eventBusKafkaAcks              string
	eventBusKafkaIdempotent        bool
	eventBusKafkaMaxRetries        int
	eventBusKafkaCompress          string
	eventBusKafkaPartitions        int
	eventBusKafkaReplicationFactor int
}

type collectorMetrics struct {
	requestsTotal          atomic.Int64
	requestsAuthErr        atomic.Int64
	requestsLimited        atomic.Int64
	requestsThrottled      atomic.Int64
	eventsAccepted         atomic.Int64
	eventsInvalid          atomic.Int64
	eventsRejected         atomic.Int64
	eventsDeduped          atomic.Int64
	sinkWriteErrors        atomic.Int64
	spoolBytes             atomic.Int64
	queueBytes             atomic.Int64
	inflightRequests       atomic.Int64
	inflightEvents         atomic.Int64
	spoolReplayCount       atomic.Int64
	cortexBridgeFlushes    atomic.Int64
	cortexBridgeEvents     atomic.Int64
	cortexBridgeErrors     atomic.Int64
	cortexBridgeDropped    atomic.Int64
	cortexBridgeQueueDepth atomic.Int64
}

type collectorState struct {
	// cfgMu guards cfg. Hot reload swaps the whole config while request
	// handlers read individual fields, so readers must go through config().
	cfgMu                    sync.RWMutex
	cfg                      collectorConfig
	startedAt                time.Time
	ingestSink               collectorevent.Sink
	hybridQueueSink          collectorevent.Sink
	secondarySinks           []namedSink
	fallbackSink             *namedSink
	ready                    atomic.Bool
	sinkHealthy              atomic.Bool
	spoolHealthy             atomic.Bool
	diskHealthy              atomic.Bool
	rateLimiter              *rate.Limiter
	metrics                  collectorMetrics
	inflightMu               sync.Mutex
	rng                      *rand.Rand
	spoolFile                *os.File
	spoolPosFile             string
	spoolBadFile             string
	spoolProcessedPos        int64
	spoolReplaying           bool
	spoolWriteOffset         int64
	spoolWriteOffsetInit     bool
	spoolWriteBuf            []byte
	spoolPosDirty            bool
	spoolPosPendingCount     int
	spoolPosLastSaved        time.Time
	spoolCheckpointBatchSize int
	spoolCheckpointInterval  time.Duration
	spoolNextCommitSeq       uint64
	enqueueMu                sync.Mutex
	spoolMu                  sync.Mutex
	spoolCommitMu            sync.Mutex
	spoolCommitCond          *sync.Cond
	spoolPending             []*spoolCommitRequest
	spoolCommitActive        bool
	spoolClosing             bool
	deliveryOrderMu          sync.Mutex
	deliveryOrderCond        *sync.Cond
	deliveryNextSeq          uint64
	deliveryQueue            chan spoolDelivery
	deliverySlots            chan struct{}
	deliverySpace            chan struct{}
	ingestClosed             bool
	deliveryWG               sync.WaitGroup
	spoolFileSyncs           atomic.Int64
	spoolPosSyncs            atomic.Int64
	spoolPosSaves            atomic.Int64
	spoolSyncHook            func(*os.File) error
	metricsInit              sync.Once
	metricsHTTP              http.Handler
	dedupeCacheOnce          sync.Once
	dedupeCache              *processing.MemoryDedupeCache
	dedupeStore              dedupeStore
	dlqMu                    sync.Mutex
	tailMu                   sync.RWMutex
	tailSubscribers          map[chan []byte]struct{}
	processorMu              sync.RWMutex
	processor                *processing.Processor
	processorClosed          bool
	schemaRegistryMu         sync.RWMutex // guards cfg.schemaRegistry against concurrent publish/list/diff/processor reads
	schemaFieldsCacheMu      sync.Mutex
	schemaFieldsCache        map[schemaFieldsCacheKey]schemaFieldsCacheEntry
	errorTriageMu            sync.RWMutex
	errorTriageLoaded        bool
	errorTriage              map[string]map[string]ErrorGroupTriageRecord
	cortexBridge             *cortexBridgeClient
	queryDB                  *sql.DB
	queryConnection          database.Connection
	databaseConnections      map[string]database.Connection
	databaseMetadata         map[string]database.Metadata
	lqlCompiler              LQLCompiler
	ingestCtx                context.Context
	ingestCancel             context.CancelFunc
	deliveryCtx              context.Context
	deliveryCancel           context.CancelFunc
	retentionStop            chan struct{}
	closeOnce                sync.Once
	eventBus                 eventbus.Bus
	keyStore                 adminKeyStore
	keyCache                 *auth.MemoryKeyCache
	keyRateLimiter           *auth.KeyRateLimiter
	wsTickets                *auth.WebSocketTicketStore
	serverSecret             []byte
	trustedCIDRs             []*net.IPNet
}

func (c *collectorConfig) buildEventBusConfig() eventbus.Config {
	cfg := eventbus.Config{
		Type:          c.eventBusType,
		Topic:         c.eventBusTopic,
		DLQTopic:      c.eventBusDLQTopic,
		ConsumerGroup: c.eventBusConsumerGroup,
		Memory: eventbus.MemoryConfig{
			BufferSize: c.eventBusMemoryBuffer,
		},
		Redis: eventbus.RedisConfig{
			Addr:              c.eventBusRedisAddr,
			Password:          c.eventBusRedisPassword,
			DB:                c.eventBusRedisDB,
			Stream:            c.eventBusRedisStream,
			Group:             c.eventBusRedisGroup,
			MaxLen:            c.eventBusRedisMaxLen,
			FetchCount:        c.eventBusRedisFetchCount,
			PendingClaimCount: c.eventBusRedisPendingClaimCount,
		},
		NATS: eventbus.NATSConfig{
			URL:             c.eventBusNATSURL,
			Stream:          c.eventBusNATSStream,
			Subject:         c.eventBusNATSSubject,
			Durable:         c.eventBusNATSDurable,
			PullMaxMessages: c.eventBusNATSPullMaxMessages,
		},
		Kafka: eventbus.KafkaConfig{
			Brokers:           c.eventBusKafkaBrokers,
			Topic:             c.eventBusKafkaTopic,
			ConsumerGroup:     c.eventBusKafkaGroup,
			Acks:              c.eventBusKafkaAcks,
			EnableIdempotence: c.eventBusKafkaIdempotent,
			MaxRetries:        c.eventBusKafkaMaxRetries,
			Compression:       c.eventBusKafkaCompress,
			Partitions:        c.eventBusKafkaPartitions,
			ReplicationFactor: c.eventBusKafkaReplicationFactor,
		},
	}
	if cfg.Topic == "" {
		cfg.Topic = "loza.events.raw"
	}
	if cfg.ConsumerGroup == "" {
		cfg.ConsumerGroup = "loza-worker"
	}
	return cfg
}

func (s *collectorState) GetMetrics() serverconfig.Metrics {
	return serverconfig.Metrics{
		RequestsTotal:   s.metrics.requestsTotal.Load(),
		RequestsAuthErr: s.metrics.requestsAuthErr.Load(),
		RequestsLimited: s.metrics.requestsLimited.Load(),
		EventsAccepted:  s.metrics.eventsAccepted.Load(),
		EventsInvalid:   s.metrics.eventsInvalid.Load(),
		EventsRejected:  s.metrics.eventsRejected.Load(),
		EventsDeduped:   s.metrics.eventsDeduped.Load(),
	}
}

func (s *collectorState) IsHealthy() bool {
	return s.sinkHealthy.Load() && s.diskHealthy.Load()
}

func (s *collectorState) IsReady() bool {
	return s.isReady()
}

func (s *collectorState) Ingest(ctx context.Context, events [][]byte) (int, error) {
	res, err := s.IngestBatch(ctx, events)
	return res.Accepted, err
}

func (s *collectorState) IngestBatch(ctx context.Context, events [][]byte) (ingest.Response, error) {
	return s.handleIngestBatch(ctx, events)
}

package fanout

import (
	"context"
	"database/sql"
	"fmt"
	"os"
	"strings"
	"time"

	"cloud.google.com/go/storage"
	collectorconfig "github.com/astraive/loza/collector/internal/config"
	collectorevent "github.com/astraive/loza/collector/internal/event"
	processing "github.com/astraive/loza/collector/internal/processing"
	"github.com/astraive/loza/collector/internal/sinks/clickhouse"
	"github.com/astraive/loza/collector/internal/sinks/duckdb"
	"github.com/astraive/loza/collector/internal/sinks/gcs"
	"github.com/astraive/loza/collector/internal/sinks/loki"
	"github.com/astraive/loza/collector/internal/sinks/otlp"
	"github.com/astraive/loza/collector/internal/sinks/postgres"
	"github.com/astraive/loza/collector/internal/sinks/s3"
	"github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/credentials"
	s3svc "github.com/aws/aws-sdk-go-v2/service/s3"
	"google.golang.org/api/option"
)

const (
	RoleSecondary  = "secondary"
	RoleFallback   = "fallback"
	SinkDuckDB     = "duckdb"
	SinkLoki       = "loki"
	SinkOTLP       = "otlp"
	SinkClickHouse = "clickhouse"
	SinkPostgres   = "postgres"
	SinkS3         = "s3"
	SinkGCS        = "gcs"
)

// Output holds the normalized configuration for a single fanout sink output.
type Output struct {
	Name                    string
	Role                    string
	SinkType                string
	Connection              string
	Enabled                 bool
	DuckDBPath              string
	DuckDBTable             string
	DuckDBRawColumn         string
	DuckDBStoreRaw          *bool
	LokiURL                 string
	LokiTenantID            string
	LokiLabels              map[string]string
	LokiBatchSize           int
	LokiFlushInterval       time.Duration
	LokiTimeout             time.Duration
	OTLPEndpoint            string
	OTLPInsecure            bool
	OTLPProtocol            string
	OTLPTimeout             time.Duration
	OTLPLogger              string
	ClickHouseAddrs         []string
	ClickHouseDatabase      string
	ClickHouseUsername      string
	ClickHousePassword      string
	ClickHouseTable         string
	ClickHouseSchema        map[string]string
	ClickHouseStoreRaw      bool
	ClickHouseLegacyRawOnly bool
	ClickHouseRawCol        string
	PostgresDSN             string
	PostgresTable           string
	PostgresSchema          map[string]string
	PostgresStoreRaw        bool
	PostgresLegacyRawOnly   bool
	PostgresRawColumn       string
	S3Bucket                string
	S3Prefix                string
	S3Region                string
	S3Endpoint              string
	S3AccessKey             string
	S3SecretKey             string
	S3Schema                map[string]string
	S3BatchSize             int
	S3FlushInterval         time.Duration
	GCSBucket               string
	GCSPrefix               string
	GCSCredentialsFile      string
	GCSSchema               map[string]string
	GCSBatchSize            int
	GCSFlushInterval        time.Duration
}

// RuntimeConfig carries the runtime defaults and binary-specific hooks needed
// to instantiate fanout sinks.
type RuntimeConfig struct {
	StorageEncryptionKey  string
	DuckDBDriver          string
	DuckDBTable           string
	DuckDBRawColumn       string
	DuckDBStoreRaw        bool
	DuckDBMaxOpenConns    int
	DuckDBMaxIdleConns    int
	DuckDBSchema          map[string]string
	DuckDBBatchSize       int
	DuckDBFlushInterval   time.Duration
	DuckDBWriterLoop      bool
	DuckDBWriterQueueSize int
	DuckDBUseAppender     bool
	DuckDBWriteTimeout    time.Duration
	DuckDBRetryAttempts   int
	DuckDBRetryBackoff    time.Duration
	Outputs               []Output
	EnsureSchema          func(db *sql.DB, table, rawColumn string, storeRaw bool) error
	ResolveConnection     func(output *Output) error
}

// Factories provides injectable sink constructors so startup cleanup and error
// handling can be tested without creating real external sinks. Any nil field
// falls back to the corresponding default constructor from DefaultFactories.
type Factories struct {
	DuckDB     func(RuntimeConfig, Output) (collectorevent.Sink, *sql.DB, error)
	Loki       func(Output) (collectorevent.Sink, error)
	OTLP       func(Output) (collectorevent.Sink, error)
	ClickHouse func(RuntimeConfig, Output) (collectorevent.Sink, error)
	Postgres   func(RuntimeConfig, Output) (collectorevent.Sink, error)
	S3         func(RuntimeConfig, Output) (collectorevent.Sink, error)
	GCS        func(RuntimeConfig, Output) (collectorevent.Sink, error)
}

// DefaultFactories returns the production sink constructors for all seven
// supported fanout sink backends.
func DefaultFactories() Factories {
	return Factories{
		DuckDB:     NewDuckDBSink,
		Loki:       NewLokiSink,
		OTLP:       NewOTLPSink,
		ClickHouse: NewClickHouseSink,
		Postgres:   NewPostgresSink,
		S3:         NewS3Sink,
		GCS:        NewGCSSink,
	}
}

func (f Factories) withDefaults() Factories {
	defaults := DefaultFactories()
	if f.DuckDB == nil {
		f.DuckDB = defaults.DuckDB
	}
	if f.Loki == nil {
		f.Loki = defaults.Loki
	}
	if f.OTLP == nil {
		f.OTLP = defaults.OTLP
	}
	if f.ClickHouse == nil {
		f.ClickHouse = defaults.ClickHouse
	}
	if f.Postgres == nil {
		f.Postgres = defaults.Postgres
	}
	if f.S3 == nil {
		f.S3 = defaults.S3
	}
	if f.GCS == nil {
		f.GCS = defaults.GCS
	}
	return f
}

// OutputsFromFile maps raw YAML fanout output configs into normalized Outputs.
func OutputsFromFile(outputs []collectorconfig.FanoutOutputConfig) []Output {
	mapped := make([]Output, 0, len(outputs))
	for _, output := range outputs {
		mapped = append(mapped, Output{
			Name:                    strings.TrimSpace(output.Name),
			Role:                    strings.ToLower(strings.TrimSpace(output.Role)),
			SinkType:                strings.ToLower(strings.TrimSpace(output.Type)),
			Connection:              strings.TrimSpace(output.Connection),
			Enabled:                 output.Enabled,
			DuckDBPath:              strings.TrimSpace(output.DuckDB.Path),
			DuckDBTable:             strings.TrimSpace(output.DuckDB.Table),
			DuckDBRawColumn:         strings.TrimSpace(output.DuckDB.RawColumn),
			DuckDBStoreRaw:          output.DuckDB.StoreRaw,
			LokiURL:                 strings.TrimSpace(output.Loki.URL),
			LokiTenantID:            strings.TrimSpace(output.Loki.TenantID),
			LokiLabels:              output.Loki.Labels,
			LokiBatchSize:           output.Loki.BatchSize,
			LokiFlushInterval:       output.Loki.FlushInterval,
			LokiTimeout:             output.Loki.Timeout,
			OTLPEndpoint:            strings.TrimSpace(output.OTLP.Endpoint),
			OTLPInsecure:            output.OTLP.Insecure,
			OTLPProtocol:            strings.ToLower(strings.TrimSpace(output.OTLP.Protocol)),
			OTLPTimeout:             output.OTLP.Timeout,
			OTLPLogger:              strings.TrimSpace(output.OTLP.Logger),
			ClickHouseAddrs:         output.ClickHouse.Addrs,
			ClickHouseDatabase:      strings.TrimSpace(output.ClickHouse.Database),
			ClickHouseUsername:      strings.TrimSpace(output.ClickHouse.Username),
			ClickHousePassword:      output.ClickHouse.Password,
			ClickHouseTable:         strings.TrimSpace(output.ClickHouse.Table),
			ClickHouseSchema:        output.ClickHouse.Schema,
			ClickHouseStoreRaw:      output.ClickHouse.StoreRaw,
			ClickHouseLegacyRawOnly: output.ClickHouse.LegacyRawOnly,
			ClickHouseRawCol:        strings.TrimSpace(output.ClickHouse.RawColumn),
			PostgresDSN:             strings.TrimSpace(output.Postgres.DSN),
			PostgresTable:           strings.TrimSpace(output.Postgres.Table),
			PostgresSchema:          output.Postgres.Schema,
			PostgresStoreRaw:        output.Postgres.StoreRaw,
			PostgresLegacyRawOnly:   output.Postgres.LegacyRawOnly,
			PostgresRawColumn:       strings.TrimSpace(output.Postgres.RawColumn),
			S3Bucket:                strings.TrimSpace(output.S3.Bucket),
			S3Prefix:                strings.TrimSpace(output.S3.Prefix),
			S3Region:                strings.TrimSpace(output.S3.Region),
			S3Endpoint:              strings.TrimSpace(output.S3.Endpoint),
			S3AccessKey:             strings.TrimSpace(output.S3.AccessKey),
			S3SecretKey:             output.S3.SecretKey,
			S3Schema:                output.S3.Schema,
			S3BatchSize:             output.S3.BatchSize,
			S3FlushInterval:         output.S3.FlushInterval,
			GCSBucket:               strings.TrimSpace(output.GCS.Bucket),
			GCSPrefix:               strings.TrimSpace(output.GCS.Prefix),
			GCSCredentialsFile:      strings.TrimSpace(output.GCS.CredentialsFile),
			GCSSchema:               output.GCS.Schema,
			GCSBatchSize:            output.GCS.BatchSize,
			GCSFlushInterval:        output.GCS.FlushInterval,
		})
	}
	return mapped
}

// ValidateRoles rejects configurations with more than one enabled fallback
// output. Without this check, CreateSinks would create a sink for every
// fallback and then silently keep only the last one, leaving the overwritten
// sinks (and their background flush loops) running but unreachable and never
// closed.
func ValidateRoles(outputs []Output) error {
	fallbacks := 0
	for _, output := range outputs {
		if output.Enabled && output.Role == RoleFallback {
			fallbacks++
		}
	}
	if fallbacks > 1 {
		return fmt.Errorf("fanout supports at most one enabled fallback output, found %d", fallbacks)
	}
	return nil
}

// closeSinks releases every resource acquired while building fanout sinks.
// Sinks own background work (flush loops and clients such as GCS's
// storage.Client), while DuckDB handles may be caller-owned, so both are
// closed. Closing an already-closed sink or handle is a safe no-op.
func closeSinks(sinks []collectorevent.Sink, dbs []*sql.DB) {
	for _, sink := range sinks {
		if sink != nil {
			_ = sink.Close(context.Background())
		}
	}
	for _, fanoutDB := range dbs {
		if fanoutDB != nil {
			_ = fanoutDB.Close()
		}
	}
}

// CreateSinks instantiates all enabled fanout sinks using factories (defaulting
// any nil constructor to DefaultFactories). On any error, all previously
// created sinks and *sql.DB handles are closed before returning.
func CreateSinks(cfg RuntimeConfig, factories Factories) ([]processing.NamedSink, *processing.NamedSink, []*sql.DB, error) {
	if err := ValidateRoles(cfg.Outputs); err != nil {
		return nil, nil, nil, err
	}

	resolvedFactories := factories.withDefaults()
	secondary := make([]processing.NamedSink, 0, len(cfg.Outputs))
	var fallback *processing.NamedSink
	dbs := make([]*sql.DB, 0, len(cfg.Outputs))
	createdSinks := make([]collectorevent.Sink, 0, len(cfg.Outputs))

	for _, output := range cfg.Outputs {
		if !output.Enabled {
			continue
		}

		if output.Connection != "" && cfg.ResolveConnection != nil {
			if err := cfg.ResolveConnection(&output); err != nil {
				closeSinks(createdSinks, dbs)
				return nil, nil, nil, err
			}
		}

		sinkType := output.SinkType
		if sinkType == "" {
			sinkType = SinkDuckDB
		}

		var (
			sink collectorevent.Sink
			db   *sql.DB
			err  error
		)

		switch sinkType {
		case SinkDuckDB:
			sink, db, err = resolvedFactories.DuckDB(cfg, output)
		case SinkLoki:
			sink, err = resolvedFactories.Loki(output)
		case SinkOTLP:
			sink, err = resolvedFactories.OTLP(output)
		case SinkClickHouse:
			sink, err = resolvedFactories.ClickHouse(cfg, output)
		case SinkPostgres:
			sink, err = resolvedFactories.Postgres(cfg, output)
		case SinkS3:
			sink, err = resolvedFactories.S3(cfg, output)
		case SinkGCS:
			sink, err = resolvedFactories.GCS(cfg, output)
		default:
			closeSinks(createdSinks, dbs)
			return nil, nil, nil, fmt.Errorf("fanout output %q: unsupported type %q", output.Name, sinkType)
		}

		if sink != nil {
			createdSinks = append(createdSinks, sink)
		}
		if db != nil {
			dbs = append(dbs, db)
		}
		if err != nil {
			closeSinks(createdSinks, dbs)
			return nil, nil, nil, err
		}

		named := processing.NamedSink{Name: output.Name, Sink: sink}
		if output.Role == RoleFallback {
			fallback = &named
			continue
		}
		secondary = append(secondary, named)
	}

	return secondary, fallback, dbs, nil
}

// NewDuckDBSink opens a DuckDB database handle, invokes cfg.EnsureSchema when
// set, and constructs a DuckDB fanout sink.
func NewDuckDBSink(cfg RuntimeConfig, output Output) (collectorevent.Sink, *sql.DB, error) {
	path := strings.TrimSpace(output.DuckDBPath)
	if path == "" {
		return nil, nil, fmt.Errorf("fanout output %q: duckdb.path must not be empty", output.Name)
	}
	table := strings.TrimSpace(output.DuckDBTable)
	if table == "" {
		table = cfg.DuckDBTable
	}
	rawColumn := strings.TrimSpace(output.DuckDBRawColumn)
	if rawColumn == "" {
		rawColumn = cfg.DuckDBRawColumn
	}
	storeRaw := cfg.DuckDBStoreRaw
	if output.DuckDBStoreRaw != nil {
		storeRaw = *output.DuckDBStoreRaw
	}

	db, err := sql.Open(cfg.DuckDBDriver, path)
	if err != nil {
		return nil, nil, fmt.Errorf("fanout output %q: open duckdb: %w", output.Name, err)
	}
	db.SetMaxOpenConns(cfg.DuckDBMaxOpenConns)
	db.SetMaxIdleConns(cfg.DuckDBMaxIdleConns)

	if cfg.EnsureSchema != nil {
		if err := cfg.EnsureSchema(db, table, rawColumn, storeRaw); err != nil {
			_ = db.Close()
			return nil, nil, fmt.Errorf("fanout output %q: ensure schema: %w", output.Name, err)
		}
	}

	sink, err := duckdb.New(duckdb.Config{
		DB:              db,
		Driver:          cfg.DuckDBDriver,
		Table:           table,
		StoreRaw:        storeRaw,
		RawColumn:       rawColumn,
		Schema:          cfg.DuckDBSchema,
		BatchSize:       cfg.DuckDBBatchSize,
		FlushInterval:   cfg.DuckDBFlushInterval,
		WriterLoop:      cfg.DuckDBWriterLoop,
		WriterQueueSize: cfg.DuckDBWriterQueueSize,
		UseAppender:     cfg.DuckDBUseAppender,
		WriteTimeout:    cfg.DuckDBWriteTimeout,
		RetryAttempts:   cfg.DuckDBRetryAttempts,
		RetryBackoff:    cfg.DuckDBRetryBackoff,
		EncryptRaw:      strings.TrimSpace(cfg.StorageEncryptionKey) != "",
		EncryptKey:      cfg.StorageEncryptionKey,
	})
	if err != nil {
		_ = db.Close()
		return nil, nil, fmt.Errorf("fanout output %q: create sink: %w", output.Name, err)
	}
	return sink, db, nil
}

// NewLokiSink constructs a Loki fanout sink.
func NewLokiSink(output Output) (collectorevent.Sink, error) {
	if strings.TrimSpace(output.LokiURL) == "" {
		return nil, fmt.Errorf("fanout output %q: loki.url must not be empty", output.Name)
	}
	return loki.New(loki.Config{
		URL:           output.LokiURL,
		TenantID:      output.LokiTenantID,
		Labels:        output.LokiLabels,
		BatchSize:     output.LokiBatchSize,
		FlushInterval: output.LokiFlushInterval,
		Timeout:       output.LokiTimeout,
	})
}

// NewOTLPSink constructs an OTLP fanout sink.
func NewOTLPSink(output Output) (collectorevent.Sink, error) {
	if strings.TrimSpace(output.OTLPEndpoint) == "" {
		return nil, fmt.Errorf("fanout output %q: otlp.endpoint must not be empty", output.Name)
	}
	return otlp.New(context.Background(), otlp.Config{
		Endpoint: output.OTLPEndpoint,
		Insecure: output.OTLPInsecure,
		Protocol: output.OTLPProtocol,
		Timeout:  output.OTLPTimeout,
		Logger:   output.OTLPLogger,
	})
}

// NewClickHouseSink constructs a ClickHouse fanout sink.
// When no custom schema is configured and ClickHouseLegacyRawOnly is false, it
// defaults to projecting the standardized core columns with StoreRaw enabled.
func NewClickHouseSink(cfg RuntimeConfig, output Output) (collectorevent.Sink, error) {
	if len(output.ClickHouseAddrs) == 0 {
		return nil, fmt.Errorf("fanout output %q: clickhouse.addrs must not be empty", output.Name)
	}
	schema := output.ClickHouseSchema
	storeRaw := output.ClickHouseStoreRaw
	if len(schema) == 0 && !output.ClickHouseLegacyRawOnly {
		schema = clickhouse.DefaultCoreProjectionSchema()
		storeRaw = true
	}
	return clickhouse.New(clickhouse.Config{
		Addrs:      output.ClickHouseAddrs,
		Database:   output.ClickHouseDatabase,
		Username:   output.ClickHouseUsername,
		Password:   output.ClickHousePassword,
		Table:      output.ClickHouseTable,
		Schema:     schema,
		StoreRaw:   storeRaw,
		RawColumn:  output.ClickHouseRawCol,
		EncryptRaw: strings.TrimSpace(cfg.StorageEncryptionKey) != "",
		EncryptKey: cfg.StorageEncryptionKey,
	})
}

// NewPostgresSink constructs a Postgres fanout sink.
// When no custom schema is configured and PostgresLegacyRawOnly is false, it
// defaults to projecting the standardized core columns with StoreRaw enabled.
func NewPostgresSink(cfg RuntimeConfig, output Output) (collectorevent.Sink, error) {
	if strings.TrimSpace(output.PostgresDSN) == "" {
		return nil, fmt.Errorf("fanout output %q: postgres.dsn must not be empty", output.Name)
	}
	schema := output.PostgresSchema
	storeRaw := output.PostgresStoreRaw
	if len(schema) == 0 && !output.PostgresLegacyRawOnly {
		schema = postgres.DefaultCoreProjectionSchema()
		storeRaw = true
	}
	return postgres.New(context.Background(), postgres.Config{
		DSN:        output.PostgresDSN,
		Table:      output.PostgresTable,
		Schema:     schema,
		StoreRaw:   storeRaw,
		RawColumn:  output.PostgresRawColumn,
		EncryptRaw: strings.TrimSpace(cfg.StorageEncryptionKey) != "",
		EncryptKey: cfg.StorageEncryptionKey,
	})
}

// NewS3Sink constructs an S3 fanout sink.
func NewS3Sink(cfg RuntimeConfig, output Output) (collectorevent.Sink, error) {
	if output.S3Bucket == "" {
		return nil, fmt.Errorf("fanout output %q: s3.bucket must not be empty", output.Name)
	}

	cfgOpts := []func(*config.LoadOptions) error{}
	if output.S3Region != "" {
		cfgOpts = append(cfgOpts, config.WithRegion(output.S3Region))
	}
	if output.S3AccessKey != "" && output.S3SecretKey != "" {
		cfgOpts = append(cfgOpts, config.WithCredentialsProvider(credentials.NewStaticCredentialsProvider(output.S3AccessKey, output.S3SecretKey, "")))
	}

	awsCfg, err := config.LoadDefaultConfig(context.Background(), cfgOpts...)
	if err != nil {
		return nil, fmt.Errorf("fanout output %q: load aws config: %w", output.Name, err)
	}

	s3Client := s3svc.NewFromConfig(awsCfg, func(o *s3svc.Options) {
		if output.S3Endpoint != "" {
			o.BaseEndpoint = &output.S3Endpoint
		}
	})

	return s3.New(s3.Config{
		Client:        s3Client,
		Bucket:        output.S3Bucket,
		Prefix:        output.S3Prefix,
		Schema:        output.S3Schema,
		BatchSize:     output.S3BatchSize,
		FlushInterval: output.S3FlushInterval,
		EncryptKey:    cfg.StorageEncryptionKey,
	})
}

// NewGCSSink constructs a GCS fanout sink.
func NewGCSSink(cfg RuntimeConfig, output Output) (collectorevent.Sink, error) {
	if output.GCSBucket == "" {
		return nil, fmt.Errorf("fanout output %q: gcs.bucket must not be empty", output.Name)
	}

	ctx := context.Background()
	opts := []option.ClientOption{}
	if output.GCSCredentialsFile != "" {
		credsJSON, err := os.ReadFile(output.GCSCredentialsFile)
		if err != nil {
			return nil, fmt.Errorf("fanout output %q: read gcs creds: %w", output.Name, err)
		}
		//nolint:staticcheck // file-based GCS auth
		opts = append(opts, option.WithCredentialsJSON(credsJSON))
	}

	gcsClient, err := storage.NewClient(ctx, opts...)
	if err != nil {
		return nil, fmt.Errorf("fanout output %q: create gcs client: %w", output.Name, err)
	}

	return gcs.New(gcs.Config{
		Client:        gcsClient,
		Bucket:        output.GCSBucket,
		Prefix:        output.GCSPrefix,
		Schema:        output.GCSSchema,
		BatchSize:     output.GCSBatchSize,
		FlushInterval: output.GCSFlushInterval,
		EncryptKey:    cfg.StorageEncryptionKey,
	})
}

// SinksForShutdown returns the deduplicated list of non-nil sinks to flush and
// close during shutdown: primary first, followed by secondary sinks and the
// optional fallback sink.
func SinksForShutdown(primary collectorevent.Sink, secondary []processing.NamedSink, fallback *processing.NamedSink) []processing.NamedSink {
	sinks := []processing.NamedSink{{Name: "primary", Sink: primary}}
	sinks = append(sinks, secondary...)
	if fallback != nil {
		sinks = append(sinks, *fallback)
	}
	seen := make(map[string]struct{}, len(sinks))
	out := make([]processing.NamedSink, 0, len(sinks))
	for _, sink := range sinks {
		if sink.Sink == nil {
			continue
		}
		if _, ok := seen[sink.Name]; ok {
			continue
		}
		seen[sink.Name] = struct{}{}
		out = append(out, sink)
	}
	return out
}

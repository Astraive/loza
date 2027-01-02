package fanout

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"net/http"
	"strings"
	"sync"
	"testing"
	"time"

	"cloud.google.com/go/storage"
	collectorconfig "github.com/astraive/loza/collector/internal/config"
	collectorevent "github.com/astraive/loza/collector/internal/event"
	processing "github.com/astraive/loza/collector/internal/processing"
	"google.golang.org/api/option"
)

type stubSink struct {
	mu         sync.Mutex
	name       string
	closeCalls int
}

func (s *stubSink) Name() string { return s.name }
func (s *stubSink) WriteEvent(context.Context, []byte, *collectorevent.Event) error {
	return nil
}
func (s *stubSink) Flush(context.Context) error { return nil }
func (s *stubSink) Close(context.Context) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.closeCalls++
	return nil
}
func (s *stubSink) CloseCount() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.closeCalls
}

var testDriverOnce sync.Once

type noopDriver struct{}
type noopConn struct{}

func (noopDriver) Open(string) (driver.Conn, error) { return noopConn{}, nil }
func (noopConn) Prepare(string) (driver.Stmt, error) {
	return nil, errors.New("not implemented")
}
func (noopConn) Close() error              { return nil }
func (noopConn) Begin() (driver.Tx, error) { return nil, errors.New("not implemented") }

func newTestDB(t *testing.T) *sql.DB {
	t.Helper()
	testDriverOnce.Do(func() {
		sql.Register("loza_internal_fanout_noop", noopDriver{})
	})
	db, err := sql.Open("loza_internal_fanout_noop", "")
	if err != nil {
		t.Fatalf("open noop db: %v", err)
	}
	if err := db.Ping(); err != nil {
		t.Fatalf("ping noop db: %v", err)
	}
	t.Cleanup(func() { _ = db.Close() })
	return db
}

func TestOutputsFromFileNormalizesFields(t *testing.T) {
	storeRaw := true
	raw := []collectorconfig.FanoutOutputConfig{{
		Name:       "  archive  ",
		Role:       "  FALLBACK ",
		Type:       "  PostgreS ",
		Connection: "  pg-main ",
		Enabled:    true,
		DuckDB: collectorconfig.FanoutDuckDBConfig{
			Path:      " /tmp/out.duckdb ",
			Table:     " events ",
			RawColumn: " raw ",
			StoreRaw:  &storeRaw,
		},
		Loki: collectorconfig.FanoutLokiConfig{
			URL:           " http://loki:3100 ",
			TenantID:      " tenant-a ",
			Labels:        map[string]string{"env": "prod"},
			BatchSize:     100,
			FlushInterval: 2 * time.Second,
			Timeout:       5 * time.Second,
		},
		OTLP: collectorconfig.FanoutOTLPConfig{
			Endpoint: " otel:4317 ",
			Insecure: true,
			Protocol: " GRPC ",
			Timeout:  3 * time.Second,
			Logger:   " loza ",
		},
		ClickHouse: collectorconfig.FanoutClickHouseConfig{
			Addrs:     []string{"ch:9000"},
			Database:  " analytics ",
			Username:  " writer ",
			Password:  " keep spaces ",
			Table:     " events ",
			Schema:    map[string]string{"id": "id"},
			StoreRaw:  true,
			RawColumn: " raw_json ",
		},
		Postgres: collectorconfig.FanoutPostgresConfig{
			DSN:       " postgres://db/events ",
			Table:     " pg_events ",
			Schema:    map[string]string{"id": "id"},
			StoreRaw:  true,
			RawColumn: " raw_pg ",
		},
		S3: collectorconfig.FanoutS3Config{
			Bucket:        " my-bucket ",
			Prefix:        " logs/ ",
			Region:        " us-east-1 ",
			Endpoint:      " http://minio:9000 ",
			AccessKey:     " ak ",
			SecretKey:     " sk ",
			Schema:        map[string]string{"id": "id"},
			BatchSize:     50,
			FlushInterval: time.Second,
		},
		GCS: collectorconfig.FanoutGCSConfig{
			Bucket:          " gcs-bucket ",
			Prefix:          " events/ ",
			CredentialsFile: " /creds.json ",
			Schema:          map[string]string{"id": "id"},
			BatchSize:       25,
			FlushInterval:   4 * time.Second,
		},
	}}

	got := OutputsFromFile(raw)
	if len(got) != 1 {
		t.Fatalf("len(OutputsFromFile) = %d, want 1", len(got))
	}
	o := got[0]
	if o.Name != "archive" || o.Role != RoleFallback || o.SinkType != SinkPostgres || o.Connection != "pg-main" || !o.Enabled {
		t.Fatalf("unexpected header fields: %+v", o)
	}
	if o.DuckDBPath != "/tmp/out.duckdb" || o.DuckDBTable != "events" || o.DuckDBRawColumn != "raw" || o.DuckDBStoreRaw != &storeRaw {
		t.Fatalf("unexpected duckdb fields: %+v", o)
	}
	if o.OTLPProtocol != "grpc" || o.ClickHousePassword != " keep spaces " || o.S3SecretKey != " sk " {
		t.Fatalf("unexpected normalization: protocol=%q chPass=%q s3Secret=%q", o.OTLPProtocol, o.ClickHousePassword, o.S3SecretKey)
	}
	if o.GCSBucket != "gcs-bucket" || o.GCSCredentialsFile != "/creds.json" {
		t.Fatalf("unexpected gcs fields: %+v", o)
	}
}

func TestValidateRoles(t *testing.T) {
	if err := ValidateRoles([]Output{
		{Name: "fb-1", Role: RoleFallback, Enabled: true},
		{Name: "fb-disabled", Role: RoleFallback, Enabled: false},
		{Name: "", Role: RoleSecondary, Enabled: false},
		{Name: "primary", Role: RoleSecondary, Enabled: false},
		{Name: "sec", Role: RoleSecondary, Enabled: true},
	}); err != nil {
		t.Fatalf("ValidateRoles rejected valid config: %v", err)
	}

	tests := []struct {
		name    string
		outputs []Output
		wantErr string
	}{
		{
			name: "multiple enabled fallbacks",
			outputs: []Output{
				{Name: "fb-1", Role: RoleFallback, Enabled: true},
				{Name: "fb-2", Role: RoleFallback, Enabled: true},
			},
			wantErr: "at most one enabled fallback output, found 2",
		},
		{
			name: "empty enabled output name",
			outputs: []Output{
				{Name: "", Role: RoleSecondary, Enabled: true},
			},
			wantErr: "must not be empty",
		},
		{
			name: "whitespace enabled output name",
			outputs: []Output{
				{Name: "   ", Role: RoleSecondary, Enabled: true},
			},
			wantErr: "must not be empty",
		},
		{
			name: "reserved primary name",
			outputs: []Output{
				{Name: "primary", Role: RoleSecondary, Enabled: true},
			},
			wantErr: "reserved",
		},
		{
			name: "reserved PRIMARY name case-insensitive",
			outputs: []Output{
				{Name: " PRIMARY ", Role: RoleFallback, Enabled: true},
			},
			wantErr: "reserved",
		},
		{
			name: "duplicate enabled output names",
			outputs: []Output{
				{Name: "archive", Role: RoleSecondary, Enabled: true},
				{Name: "archive", Role: RoleFallback, Enabled: true},
			},
			wantErr: "duplicate enabled fanout output name",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := ValidateRoles(tt.outputs)
			if err == nil || !strings.Contains(err.Error(), tt.wantErr) {
				t.Fatalf("ValidateRoles(%s) = %v, want substring %q", tt.name, err, tt.wantErr)
			}
		})
	}
}

func TestSinksForShutdownDeduplicatesByInstanceAndSkipsNil(t *testing.T) {
	primary := &stubSink{name: "primary"}
	sec1 := &stubSink{name: "sec1"}
	secSameNameDifferentInstance := &stubSink{name: "sec1"}
	secPrimaryNameDifferentInstance := &stubSink{name: "primary"}
	fb := &stubSink{name: "fb"}

	got := SinksForShutdown(
		primary,
		[]processing.NamedSink{
			{Name: "sec1", Sink: sec1},
			{Name: "nil-sink", Sink: nil},
			{Name: "sec1-alias", Sink: sec1},
			{Name: "sec1", Sink: secSameNameDifferentInstance},
			{Name: "primary", Sink: secPrimaryNameDifferentInstance},
			{Name: "primary-dup", Sink: primary},
		},
		&processing.NamedSink{Name: "fb", Sink: fb},
	)
	if len(got) != 5 {
		t.Fatalf("len(SinksForShutdown) = %d, want 5: %+v", len(got), got)
	}
	wantSinks := []collectorevent.Sink{
		primary,
		sec1,
		secSameNameDifferentInstance,
		secPrimaryNameDifferentInstance,
		fb,
	}
	for i, want := range wantSinks {
		if got[i].Sink != want {
			t.Fatalf("got[%d].Sink = %p, want %p", i, got[i].Sink, want)
		}
	}
}

func TestNewGCSSinkClosesClientOnSinkInitError(t *testing.T) {
	origNew := newGCSClient
	origClose := closeGCSClient
	t.Cleanup(func() {
		newGCSClient = origNew
		closeGCSClient = origClose
	})

	var (
		createdClient *storage.Client
		closedClient  *storage.Client
		closeCalls    int
	)
	newGCSClient = func(ctx context.Context, _ ...option.ClientOption) (*storage.Client, error) {
		c, err := storage.NewClient(ctx, option.WithoutAuthentication(), option.WithHTTPClient(http.DefaultClient))
		if err != nil {
			return nil, err
		}
		createdClient = c
		return c, nil
	}
	closeGCSClient = func(c *storage.Client) error {
		closeCalls++
		closedClient = c
		return c.Close()
	}

	sink, err := NewGCSSink(RuntimeConfig{}, Output{
		Name:      "gcs-bad-schema",
		GCSBucket: "test-bucket",
		GCSSchema: map[string]string{"": "event_id"},
	})
	if err == nil {
		t.Fatal("expected NewGCSSink to fail on invalid gcs schema")
	}
	if sink != nil {
		t.Fatalf("expected nil sink on error, got %v", sink)
	}
	if closeCalls != 1 {
		t.Fatalf("expected gcsClient.Close to be called once, got %d", closeCalls)
	}
	if closedClient == nil || closedClient != createdClient {
		t.Fatalf("expected created gcsClient to be closed, got %p vs %p", closedClient, createdClient)
	}
}

func TestPostgresDSNDefaultsAndFormatting(t *testing.T) {
	gotDefault := PostgresDSN(" db.internal ", 0, " events ", "alice", "s3cr3t", "")
	wantDefault := "postgres://alice:s3cr3t@db.internal:5432/events?sslmode=require"
	if gotDefault != wantDefault {
		t.Fatalf("PostgresDSN default = %q, want %q", gotDefault, wantDefault)
	}

	gotCustom := PostgresDSN("db.internal", 5433, "events", "alice", "s3cr3t", " disable ")
	wantCustom := "postgres://alice:s3cr3t@db.internal:5433/events?sslmode=disable"
	if gotCustom != wantCustom {
		t.Fatalf("PostgresDSN custom = %q, want %q", gotCustom, wantCustom)
	}
}

func TestApplyConnectionFields(t *testing.T) {
	t.Run("duckdb", func(t *testing.T) {
		var out Output
		ApplyConnectionFields(&out, DatabaseConnection{
			Backend:   SinkDuckDB,
			Path:      " /data/out.db ",
			Table:     " events ",
			RawColumn: " raw ",
			StoreRaw:  true,
		})
		if out.DuckDBPath != "/data/out.db" || out.DuckDBTable != "events" || out.DuckDBRawColumn != "raw" {
			t.Fatalf("unexpected duckdb output: %+v", out)
		}
		if out.DuckDBStoreRaw == nil || !*out.DuckDBStoreRaw {
			t.Fatalf("expected DuckDBStoreRaw=true, got %v", out.DuckDBStoreRaw)
		}
	})

	t.Run("postgres", func(t *testing.T) {
		var out Output
		ApplyConnectionFields(&out, DatabaseConnection{
			Backend:   "postgresql",
			Host:      "pg.internal",
			Port:      0,
			Database:  "loza",
			Username:  "u",
			Password:  "p",
			SSLMode:   "",
			Table:     " events ",
			RawColumn: " raw ",
			StoreRaw:  true,
			Schema:    map[string]string{"a": "b"},
		})
		if out.PostgresDSN != "postgres://u:p@pg.internal:5432/loza?sslmode=require" {
			t.Fatalf("unexpected postgres DSN: %q", out.PostgresDSN)
		}
		if out.PostgresTable != "events" || out.PostgresRawColumn != "raw" || !out.PostgresStoreRaw || out.PostgresSchema["a"] != "b" {
			t.Fatalf("unexpected postgres output: %+v", out)
		}
	})

	t.Run("clickhouse", func(t *testing.T) {
		var out Output
		hosts := []string{"ch1:9000", "ch2:9000"}
		ApplyConnectionFields(&out, DatabaseConnection{
			Backend:   SinkClickHouse,
			Hosts:     hosts,
			Database:  " analytics ",
			Username:  "user",
			Password:  "pass",
			Table:     " events ",
			RawColumn: " raw ",
			StoreRaw:  true,
			Schema:    map[string]string{"k": "v"},
		})
		hosts[0] = "mutated"
		if len(out.ClickHouseAddrs) != 2 || out.ClickHouseAddrs[0] != "ch1:9000" {
			t.Fatalf("ClickHouseAddrs was not cloned: %v", out.ClickHouseAddrs)
		}
		if out.ClickHouseDatabase != "analytics" || out.ClickHouseUsername != "user" || out.ClickHousePassword != "pass" || out.ClickHouseTable != "events" || out.ClickHouseRawCol != "raw" || !out.ClickHouseStoreRaw {
			t.Fatalf("unexpected clickhouse output: %+v", out)
		}
	})
}

func TestCreateSinksCleanupOnError(t *testing.T) {
	firstSink := &stubSink{name: "first"}
	failedSink := &stubSink{name: "failed"}
	firstDB := newTestDB(t)
	failedDB := newTestDB(t)

	cfg := RuntimeConfig{
		Outputs: []Output{
			{Name: "disabled", Enabled: false, SinkType: "bogus"},
			{Name: "first", Role: RoleSecondary, SinkType: SinkDuckDB, Enabled: true},
			{Name: "second", Role: RoleFallback, SinkType: SinkDuckDB, Enabled: true},
		},
	}
	factories := Factories{
		DuckDB: func(_ RuntimeConfig, output Output) (collectorevent.Sink, *sql.DB, error) {
			if output.Name == "first" {
				return firstSink, firstDB, nil
			}
			return failedSink, failedDB, errors.New("boom")
		},
	}

	secondary, fallback, dbs, err := CreateSinks(cfg, factories)
	if err == nil || !strings.Contains(err.Error(), "boom") {
		t.Fatalf("expected boom error, got %v", err)
	}
	if secondary != nil || fallback != nil || dbs != nil {
		t.Fatalf("expected nil outputs on error, got secondary=%v fallback=%v dbs=%v", secondary, fallback, dbs)
	}
	if firstSink.CloseCount() != 1 || failedSink.CloseCount() != 1 {
		t.Fatalf("close counts = first:%d failed:%d, want 1 each", firstSink.CloseCount(), failedSink.CloseCount())
	}
	if err := firstDB.Ping(); err == nil {
		t.Fatal("expected firstDB to be closed")
	}
	if err := failedDB.Ping(); err == nil {
		t.Fatal("expected failedDB to be closed")
	}
}

func TestCreateSinksCleanupOnResolveConnectionError(t *testing.T) {
	firstSink := &stubSink{name: "first"}
	cfg := RuntimeConfig{
		Outputs: []Output{
			{Name: "first", Enabled: true, SinkType: SinkLoki},
			{Name: "second", Enabled: true, SinkType: SinkLoki, Connection: "missing"},
		},
		ResolveConnection: func(output *Output) error {
			return errors.New("unknown database connection")
		},
	}
	factories := Factories{
		Loki: func(Output) (collectorevent.Sink, error) {
			return firstSink, nil
		},
	}

	_, _, _, err := CreateSinks(cfg, factories)
	if err == nil || !strings.Contains(err.Error(), "unknown database connection") {
		t.Fatalf("expected connection error, got %v", err)
	}
	if firstSink.CloseCount() != 1 {
		t.Fatalf("expected firstSink to be closed once, got %d", firstSink.CloseCount())
	}
}

func TestCreateSinksConstructorValidationErrors(t *testing.T) {
	tests := []struct {
		name    string
		output  Output
		wantErr string
	}{
		{"duckdb empty path", Output{Name: "d", Enabled: true, SinkType: SinkDuckDB}, "duckdb.path must not be empty"},
		{"loki empty url", Output{Name: "l", Enabled: true, SinkType: SinkLoki}, "loki.url must not be empty"},
		{"otlp empty endpoint", Output{Name: "o", Enabled: true, SinkType: SinkOTLP}, "otlp.endpoint must not be empty"},
		{"clickhouse empty addrs", Output{Name: "c", Enabled: true, SinkType: SinkClickHouse}, "clickhouse.addrs must not be empty"},
		{"postgres empty dsn", Output{Name: "p", Enabled: true, SinkType: SinkPostgres}, "postgres.dsn must not be empty"},
		{"s3 empty bucket", Output{Name: "s", Enabled: true, SinkType: SinkS3}, "s3.bucket must not be empty"},
		{"gcs empty bucket", Output{Name: "g", Enabled: true, SinkType: SinkGCS}, "gcs.bucket must not be empty"},
		{"unsupported type", Output{Name: "u", Enabled: true, SinkType: "unknown"}, "unsupported type"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, _, _, err := CreateSinks(RuntimeConfig{Outputs: []Output{tt.output}}, Factories{})
			if err == nil || !strings.Contains(err.Error(), tt.wantErr) {
				t.Fatalf("CreateSinks(%s) err = %v, want substring %q", tt.name, err, tt.wantErr)
			}
		})
	}
}

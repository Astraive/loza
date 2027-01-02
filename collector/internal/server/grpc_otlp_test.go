package server

import (
	"context"
	"encoding/json"
	"sync"
	"testing"
	"time"

	"github.com/astraive/loza/collector/internal/auth"
	"github.com/astraive/loza/collector/internal/ingest"
	speccontract "github.com/astraive/loza/spec/generated/go/contract"
	"github.com/stretchr/testify/require"
	collectorlogsv1 "go.opentelemetry.io/proto/otlp/collector/logs/v1"
	collectormetricsv1 "go.opentelemetry.io/proto/otlp/collector/metrics/v1"
	collectortracev1 "go.opentelemetry.io/proto/otlp/collector/trace/v1"
	commonv1 "go.opentelemetry.io/proto/otlp/common/v1"
	logsv1 "go.opentelemetry.io/proto/otlp/logs/v1"
	metricsv1 "go.opentelemetry.io/proto/otlp/metrics/v1"
	resourcev1 "go.opentelemetry.io/proto/otlp/resource/v1"
	tracev1 "go.opentelemetry.io/proto/otlp/trace/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

type recordingState struct {
	mu      sync.Mutex
	events  [][]byte
	ready   bool
	healthy bool
}

func (r *recordingState) IsReady() bool   { return r.ready }
func (r *recordingState) IsHealthy() bool { return r.healthy }
func (r *recordingState) GetMetrics() Metrics {
	r.mu.Lock()
	defer r.mu.Unlock()
	return Metrics{EventsAccepted: int64(len(r.events))}
}
func (r *recordingState) Ingest(ctx context.Context, events [][]byte) (int, error) {
	res, err := r.IngestBatch(ctx, events)
	return res.Accepted, err
}
func (r *recordingState) IngestBatch(_ context.Context, events [][]byte) (ingest.Response, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	for _, ev := range events {
		r.events = append(r.events, append([]byte(nil), ev...))
	}
	resp := ingest.Response{Accepted: len(events)}
	resp.Finalize()
	return resp, nil
}
func (r *recordingState) snapshot() [][]byte {
	r.mu.Lock()
	defer r.mu.Unlock()
	out := make([][]byte, len(r.events))
	copy(out, r.events)
	return out
}

type staticKeyStore struct {
	keys map[string]*auth.KeyRecord
}

func (s *staticKeyStore) FindByKeyID(_ context.Context, keyID string) (*auth.KeyRecord, error) {
	return s.keys[keyID], nil
}
func (s *staticKeyStore) Create(_ context.Context, _ *auth.KeyRecord) error { return nil }
func (s *staticKeyStore) Revoke(_ context.Context, _ string) error          { return nil }
func (s *staticKeyStore) List(_ context.Context, _ string) ([]*auth.KeyRecord, error) {
	return nil, nil
}
func (s *staticKeyStore) UpdateLastUsed(_ context.Context, _ string) error { return nil }

func TestGRPCServer_UnifiedOTLPExportAndRBAC(t *testing.T) {
	serverSecret := []byte("grpc-otlp-test-secret")
	store := &staticKeyStore{
		keys: map[string]*auth.KeyRecord{
			"kotlp": {
				ID:         "id_otlp",
				OrgID:      "org_1",
				ProjectID:  "proj_1",
				KeyID:      "kotlp",
				SecretHash: auth.HashSecret("secret", serverSecret),
				Kind:       auth.KeyKindSecret,
				Roles:      []auth.Role{auth.RoleIngestServer},
			},
			"klogs": {
				ID:         "id_logs",
				OrgID:      "org_1",
				ProjectID:  "proj_1",
				KeyID:      "klogs",
				SecretHash: auth.HashSecret("secret", serverSecret),
				Kind:       auth.KeyKindSecret,
				Roles:      []auth.Role{auth.RoleClient}, // has logs:write only
			},
		},
	}

	state := &recordingState{ready: true, healthy: true}
	srv := NewGRPCServer(GRPCConfig{
		Enabled:              true,
		Port:                 "127.0.0.1:0",
		MaxConcurrentStreams: 100,
		MaxRecvMsgSize:       4 * 1024 * 1024,
		MaxSendMsgSize:       4 * 1024 * 1024,
	}, state).WithAuth(store, nil, serverSecret)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	go func() {
		_ = srv.Start(ctx)
	}()

	require.Eventually(t, func() bool {
		return srv.IsReady() && srv.lis != nil
	}, 3*time.Second, 20*time.Millisecond)
	defer func() { _ = srv.Stop(context.Background()) }()

	conn, err := grpc.NewClient(srv.lis.Addr().String(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	require.NoError(t, err)
	defer conn.Close()

	logsClient := collectorlogsv1.NewLogsServiceClient(conn)
	traceClient := collectortracev1.NewTraceServiceClient(conn)
	metricsClient := collectormetricsv1.NewMetricsServiceClient(conn)

	fullCtx := metadata.NewOutgoingContext(context.Background(), metadata.Pairs(
		"authorization", "Bearer lz_sec_live_kotlp_secret",
	))
	logsOnlyCtx := metadata.NewOutgoingContext(context.Background(), metadata.Pairs(
		"authorization", "Bearer lz_sec_live_klogs_secret",
	))

	traceID := []byte{0x01, 0x02, 0x03, 0x04, 0x05, 0x06, 0x07, 0x08, 0x09, 0x0a, 0x0b, 0x0c, 0x0d, 0x0e, 0x0f, 0x10}
	spanID := []byte{0x11, 0x12, 0x13, 0x14, 0x15, 0x16, 0x17, 0x18}

	// 1. Logs export succeeds with RoleIngestServer
	_, err = logsClient.Export(fullCtx, &collectorlogsv1.ExportLogsServiceRequest{
		ResourceLogs: []*logsv1.ResourceLogs{{
			Resource: &resourcev1.Resource{Attributes: []*commonv1.KeyValue{
				{Key: "service.name", Value: &commonv1.AnyValue{Value: &commonv1.AnyValue_StringValue{StringValue: "checkout"}}},
			}},
			ScopeLogs: []*logsv1.ScopeLogs{{LogRecords: []*logsv1.LogRecord{{
				TimeUnixNano: 1700000000000000000,
				TraceId:      traceID,
				SpanId:       spanID,
				SeverityText: "INFO",
				Body:         &commonv1.AnyValue{Value: &commonv1.AnyValue_StringValue{StringValue: "order.placed"}},
			}}}},
		}},
	})
	require.NoError(t, err)

	// 2. Traces export succeeds with RoleIngestServer
	_, err = traceClient.Export(fullCtx, &collectortracev1.ExportTraceServiceRequest{
		ResourceSpans: []*tracev1.ResourceSpans{{
			Resource: &resourcev1.Resource{Attributes: []*commonv1.KeyValue{
				{Key: "service.name", Value: &commonv1.AnyValue{Value: &commonv1.AnyValue_StringValue{StringValue: "checkout"}}},
			}},
			ScopeSpans: []*tracev1.ScopeSpans{{Spans: []*tracev1.Span{{
				TraceId:           traceID,
				SpanId:            spanID,
				Name:              "POST /checkout",
				Kind:              tracev1.Span_SPAN_KIND_SERVER,
				StartTimeUnixNano: 1700000000000000000,
				EndTimeUnixNano:   1700000000050000000,
				Status:            &tracev1.Status{Code: tracev1.Status_STATUS_CODE_OK},
			}}}},
		}},
	})
	require.NoError(t, err)

	// 3. Metrics export succeeds with RoleIngestServer
	_, err = metricsClient.Export(fullCtx, &collectormetricsv1.ExportMetricsServiceRequest{
		ResourceMetrics: []*metricsv1.ResourceMetrics{{
			Resource: &resourcev1.Resource{Attributes: []*commonv1.KeyValue{
				{Key: "service.name", Value: &commonv1.AnyValue{Value: &commonv1.AnyValue_StringValue{StringValue: "checkout"}}},
			}},
			ScopeMetrics: []*metricsv1.ScopeMetrics{{Metrics: []*metricsv1.Metric{{
				Name: "checkout.total",
				Unit: "{order}",
				Data: &metricsv1.Metric_Gauge{
					Gauge: &metricsv1.Gauge{
						DataPoints: []*metricsv1.NumberDataPoint{{
							TimeUnixNano: 1700000000000000000,
							Value:        &metricsv1.NumberDataPoint_AsInt{AsInt: 42},
						}},
					},
				},
			}}}},
		}},
	})
	require.NoError(t, err)

	// 4. RBAC: logs-only key is denied for traces and metrics, allowed for logs
	_, err = traceClient.Export(logsOnlyCtx, &collectortracev1.ExportTraceServiceRequest{})
	require.Equal(t, codes.PermissionDenied, status.Code(err))

	_, err = metricsClient.Export(logsOnlyCtx, &collectormetricsv1.ExportMetricsServiceRequest{})
	require.Equal(t, codes.PermissionDenied, status.Code(err))

	_, err = logsClient.Export(logsOnlyCtx, &collectorlogsv1.ExportLogsServiceRequest{})
	require.NoError(t, err)

	// Verify all 3 ingested events pass strict v1 contract validation and share trace_id where applicable
	events := state.snapshot()
	require.Len(t, events, 3)
	for i, raw := range events {
		require.NoError(t, speccontract.ValidateEventBytes(raw, true), "event %d failed strict validation", i)
	}
	var logEvt, spanEvt map[string]any
	require.NoError(t, json.Unmarshal(events[0], &logEvt))
	require.NoError(t, json.Unmarshal(events[1], &spanEvt))
	require.Equal(t, "0102030405060708090a0b0c0d0e0f10", logEvt["trace_id"])
	require.Equal(t, logEvt["trace_id"], spanEvt["trace_id"])
	require.Equal(t, "1112131415161718", logEvt["span_id"])
	require.Equal(t, logEvt["span_id"], spanEvt["span_id"])
}

func TestGRPCServer_OTLPSingleGrantInferenceAndPermissions(t *testing.T) {
	serverSecret := []byte("grpc-otlp-single-grant-secret")
	store := &staticKeyStore{
		keys: map[string]*auth.KeyRecord{
			"ksingle": {
				ID:         "id_single",
				OrgID:      "org_1",
				ProjectID:  "proj_1",
				KeyID:      "ksingle",
				SecretHash: auth.HashSecret("secret", serverSecret),
				Kind:       auth.KeyKindSecret,
				CollectorGrants: []auth.CollectorGrant{{
					Collector:    "payments",
					Environments: []string{"prod"},
					Permissions: map[auth.Permission]bool{
						auth.PermLogsWrite:    true,
						auth.PermTracesWrite:  true,
						auth.PermMetricsWrite: true,
					},
				}},
			},
			"ktraceonly": {
				ID:         "id_traceonly",
				OrgID:      "org_1",
				ProjectID:  "proj_1",
				KeyID:      "ktraceonly",
				SecretHash: auth.HashSecret("secret", serverSecret),
				Kind:       auth.KeyKindSecret,
				CollectorGrants: []auth.CollectorGrant{{
					Collector:    "payments",
					Environments: []string{"prod"},
					Permissions: map[auth.Permission]bool{
						auth.PermTracesWrite: true,
					},
				}},
			},
			"kmetriconly": {
				ID:         "id_metriconly",
				OrgID:      "org_1",
				ProjectID:  "proj_1",
				KeyID:      "kmetriconly",
				SecretHash: auth.HashSecret("secret", serverSecret),
				Kind:       auth.KeyKindSecret,
				CollectorGrants: []auth.CollectorGrant{{
					Collector:    "payments",
					Environments: []string{"prod"},
					Permissions: map[auth.Permission]bool{
						auth.PermMetricsWrite: true,
					},
				}},
			},
			"kmulti": {
				ID:         "id_multi",
				OrgID:      "org_1",
				ProjectID:  "proj_1",
				KeyID:      "kmulti",
				SecretHash: auth.HashSecret("secret", serverSecret),
				Kind:       auth.KeyKindSecret,
				CollectorGrants: []auth.CollectorGrant{
					{
						Collector:    "payments",
						Environments: []string{"prod"},
						Permissions:  map[auth.Permission]bool{auth.PermLogsWrite: true, auth.PermTracesWrite: true, auth.PermMetricsWrite: true},
					},
					{
						Collector:    "orders",
						Environments: []string{"prod"},
						Permissions:  map[auth.Permission]bool{auth.PermLogsWrite: true, auth.PermTracesWrite: true, auth.PermMetricsWrite: true},
					},
				},
			},
		},
	}

	state := &recordingState{ready: true, healthy: true}
	srv := NewGRPCServer(GRPCConfig{
		Enabled:              true,
		Port:                 "127.0.0.1:0",
		MaxConcurrentStreams: 100,
		MaxRecvMsgSize:       4 * 1024 * 1024,
		MaxSendMsgSize:       4 * 1024 * 1024,
	}, state).
		WithAuth(store, nil, serverSecret).
		WithCollectors([]string{"payments", "orders"})
	// Intentionally leave defaultCollector empty to verify single-grant inference.

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go func() { _ = srv.Start(ctx) }()
	require.Eventually(t, func() bool { return srv.IsReady() && srv.lis != nil }, 3*time.Second, 20*time.Millisecond)
	defer func() { _ = srv.Stop(context.Background()) }()

	conn, err := grpc.NewClient(srv.lis.Addr().String(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	require.NoError(t, err)
	defer conn.Close()

	logsClient := collectorlogsv1.NewLogsServiceClient(conn)
	traceClient := collectortracev1.NewTraceServiceClient(conn)
	metricsClient := collectormetricsv1.NewMetricsServiceClient(conn)

	singleCtx := metadata.NewOutgoingContext(context.Background(), metadata.Pairs(
		"authorization", "Bearer lz_sec_live_ksingle_secret",
		"x-loza-env", "prod",
	))
	// Single-grant key succeeds on Logs, Traces, and Metrics without x-loza-collector metadata.
	_, err = logsClient.Export(singleCtx, &collectorlogsv1.ExportLogsServiceRequest{})
	require.NoError(t, err)
	_, err = traceClient.Export(singleCtx, &collectortracev1.ExportTraceServiceRequest{})
	require.NoError(t, err)
	_, err = metricsClient.Export(singleCtx, &collectormetricsv1.ExportMetricsServiceRequest{})
	require.NoError(t, err)

	// Single-grant key cannot write to another collector via x-loza-collector.
	crossCtx := metadata.NewOutgoingContext(context.Background(), metadata.Pairs(
		"authorization", "Bearer lz_sec_live_ksingle_secret",
		"x-loza-collector", "orders",
		"x-loza-env", "prod",
	))
	_, err = logsClient.Export(crossCtx, &collectorlogsv1.ExportLogsServiceRequest{})
	require.Equal(t, codes.PermissionDenied, status.Code(err))

	// Traces-only and metrics-only scoped keys honor PermTracesWrite and PermMetricsWrite.
	traceOnlyCtx := metadata.NewOutgoingContext(context.Background(), metadata.Pairs(
		"authorization", "Bearer lz_sec_live_ktraceonly_secret",
		"x-loza-env", "prod",
	))
	_, err = traceClient.Export(traceOnlyCtx, &collectortracev1.ExportTraceServiceRequest{})
	require.NoError(t, err)
	_, err = metricsClient.Export(traceOnlyCtx, &collectormetricsv1.ExportMetricsServiceRequest{})
	require.Equal(t, codes.PermissionDenied, status.Code(err))

	metricOnlyCtx := metadata.NewOutgoingContext(context.Background(), metadata.Pairs(
		"authorization", "Bearer lz_sec_live_kmetriconly_secret",
		"x-loza-env", "prod",
	))
	_, err = metricsClient.Export(metricOnlyCtx, &collectormetricsv1.ExportMetricsServiceRequest{})
	require.NoError(t, err)
	_, err = traceClient.Export(metricOnlyCtx, &collectortracev1.ExportTraceServiceRequest{})
	require.Equal(t, codes.PermissionDenied, status.Code(err))

	// Multi-grant key without x-loza-collector is rejected as ambiguous; with x-loza-collector succeeds.
	multiAmbiguousCtx := metadata.NewOutgoingContext(context.Background(), metadata.Pairs(
		"authorization", "Bearer lz_sec_live_kmulti_secret",
		"x-loza-env", "prod",
	))
	_, err = traceClient.Export(multiAmbiguousCtx, &collectortracev1.ExportTraceServiceRequest{})
	require.Equal(t, codes.PermissionDenied, status.Code(err))

	multiExplicitCtx := metadata.NewOutgoingContext(context.Background(), metadata.Pairs(
		"authorization", "Bearer lz_sec_live_kmulti_secret",
		"x-loza-collector", "orders",
		"x-loza-env", "prod",
	))
	_, err = traceClient.Export(multiExplicitCtx, &collectortracev1.ExportTraceServiceRequest{})
	require.NoError(t, err)
}

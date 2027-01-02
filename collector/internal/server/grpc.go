package server

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"runtime/debug"
	"strings"
	"sync/atomic"
	"time"

	"github.com/astraive/loza/collector/internal/auth"
	"github.com/astraive/loza/collector/internal/ingest"
	"github.com/astraive/loza/collector/internal/otlpconv"
	"github.com/astraive/loza/collector/internal/version"
	lozav1 "github.com/astraive/loza/gen/go/loza/core"
	"github.com/rs/zerolog/log"
	collectorlogsv1 "go.opentelemetry.io/proto/otlp/collector/logs/v1"
	collectormetricsv1 "go.opentelemetry.io/proto/otlp/collector/metrics/v1"
	collectortracev1 "go.opentelemetry.io/proto/otlp/collector/trace/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/keepalive"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

// defaultGRPCShutdownGracePeriod bounds how long a graceful gRPC stop waits
// for in-flight RPCs before forcing closure, so a single hung client cannot
// block shutdown forever.
const defaultGRPCShutdownGracePeriod = 10 * time.Second

type GRPCServer struct {
	cfg               GRPCConfig
	state             State
	ready             atomic.Bool
	lis               net.Listener
	srv               *grpc.Server
	authEnabled       bool
	allowLocalDevKeys bool
	trustedProxies    []*net.IPNet
	defaultCollector  string
	collectors        []string
	keyStore          auth.KeyStore
	keyCache          *auth.MemoryKeyCache
	serverSecret      []byte

	// shutdownGracePeriod bounds graceful stop when no shorter deadline is
	// supplied. Zero selects defaultGRPCShutdownGracePeriod. It is a field so
	// tests can exercise the shutdown path without waiting the full grace period.
	shutdownGracePeriod time.Duration
}

func (s *GRPCServer) gracePeriod() time.Duration {
	if s.shutdownGracePeriod > 0 {
		return s.shutdownGracePeriod
	}
	return defaultGRPCShutdownGracePeriod
}

func NewGRPCServer(cfg GRPCConfig, state State) *GRPCServer {
	return &GRPCServer{
		cfg:   cfg,
		state: state,
	}
}

// WithAuth configures API key authentication for the gRPC server.
// When set, UnaryAuthInterceptor and StreamAuthInterceptor are added as server options.
func (s *GRPCServer) WithAuth(store auth.KeyStore, cache *auth.MemoryKeyCache, serverSecret []byte) *GRPCServer {
	s.authEnabled = true
	s.keyStore = store
	s.keyCache = cache
	s.serverSecret = serverSecret
	return s
}

// WithAllowLocalDevKeys enables lz_local_dev_* key acceptance on this server.
func (s *GRPCServer) WithAllowLocalDevKeys(v bool) *GRPCServer {
	s.allowLocalDevKeys = v
	return s
}

// WithTrustedProxies sets the trusted proxy CIDRs for IP-based ABAC checks.
func (s *GRPCServer) WithTrustedProxies(proxies []*net.IPNet) *GRPCServer {
	s.trustedProxies = proxies
	return s
}

// WithDefaultCollector configures the fallback collector used when incoming
// gRPC requests omit x-loza-collector metadata.
func (s *GRPCServer) WithDefaultCollector(collector string) *GRPCServer {
	s.defaultCollector = strings.TrimSpace(collector)
	return s
}

// WithCollectors configures the valid collector names for collector-scoped
// gRPC authorization.
func (s *GRPCServer) WithCollectors(collectors []string) *GRPCServer {
	s.collectors = append([]string(nil), collectors...)
	return s
}

func (s *GRPCServer) Name() string { return "grpc" }

func (s *GRPCServer) Addr() string { return s.cfg.Port }

func (s *GRPCServer) IsReady() bool { return s.ready.Load() }

func (s *GRPCServer) Start(ctx context.Context) error {
	if !s.cfg.Enabled {
		return nil
	}

	var opts []grpc.ServerOption

	opts = append(opts, grpc.MaxConcurrentStreams(uint32(s.cfg.MaxConcurrentStreams)))
	opts = append(opts, grpc.MaxRecvMsgSize(s.cfg.MaxRecvMsgSize))
	opts = append(opts, grpc.MaxSendMsgSize(s.cfg.MaxSendMsgSize))

	if s.cfg.MaxConnectionAge.d > 0 || s.cfg.KeepaliveTime.d > 0 {
		kep := keepalive.EnforcementPolicy{
			MinTime: s.cfg.KeepaliveTime.d,
		}
		opts = append(opts, grpc.KeepaliveEnforcementPolicy(kep))
	}

	kvp := keepalive.ServerParameters{
		MaxConnectionAge:      s.cfg.MaxConnectionAge.d,
		MaxConnectionAgeGrace: s.cfg.MaxConnectionAgeGrace.d,
		Time:                  s.cfg.KeepaliveTime.d,
		Timeout:               s.cfg.KeepaliveTimeout.d,
	}
	opts = append(opts, grpc.KeepaliveParams(kvp))

	if s.cfg.TLSEnabled {
		creds, err := credentials.NewServerTLSFromFile(s.cfg.TLSCertFile, s.cfg.TLSKeyFile)
		if err != nil {
			return fmt.Errorf("failed to load TLS certs: %w", err)
		}
		opts = append(opts, grpc.Creds(creds))
	}

	unaryInterceptors := []grpc.UnaryServerInterceptor{unaryRecoveryInterceptor()}
	streamInterceptors := []grpc.StreamServerInterceptor{streamRecoveryInterceptor()}
	if s.authEnabled {
		grpcOpts := []auth.GRPCAuthOption{auth.GRPCWithAllowLocalDevKeys(s.allowLocalDevKeys)}
		if len(s.trustedProxies) > 0 {
			grpcOpts = append(grpcOpts, auth.GRPCWithTrustedProxies(s.trustedProxies))
		}
		if s.defaultCollector != "" {
			grpcOpts = append(grpcOpts, auth.GRPCWithDefaultCollector(s.defaultCollector))
		}
		if len(s.collectors) > 0 {
			grpcOpts = append(grpcOpts, auth.GRPCWithCollectors(s.collectors))
		}
		unaryInterceptors = append(unaryInterceptors, auth.UnaryAuthInterceptor(s.keyStore, s.keyCache, s.serverSecret, grpcOpts...))
		streamInterceptors = append(streamInterceptors, auth.StreamAuthInterceptor(s.keyStore, s.keyCache, s.serverSecret, grpcOpts...))
	}
	opts = append(opts,
		grpc.ChainUnaryInterceptor(unaryInterceptors...),
		grpc.ChainStreamInterceptor(streamInterceptors...),
	)

	s.srv = grpc.NewServer(opts...)

	lozav1.RegisterCollectorServiceServer(s.srv, &collectorSvcServer{state: s.state})
	lozav1.RegisterLogIngestServer(s.srv, &logIngestSvcServer{state: s.state, defaultCollector: s.defaultCollector})
	lozav1.RegisterLozaIngestServer(s.srv, &lozaIngestSvcServer{state: s.state, defaultCollector: s.defaultCollector})
	lozav1.RegisterCollectorIngestServer(s.srv, &collectorIngestServer{state: s.state, defaultCollector: s.defaultCollector})
	collectorlogsv1.RegisterLogsServiceServer(s.srv, &otlpLogsServiceServer{
		state:               s.state,
		defaultCollector:    s.defaultCollector,
		maxEventsPerRequest: s.cfg.MaxEventsPerRequest,
	})
	collectortracev1.RegisterTraceServiceServer(s.srv, &otlpTraceServiceServer{
		state:               s.state,
		defaultCollector:    s.defaultCollector,
		maxEventsPerRequest: s.cfg.MaxEventsPerRequest,
	})
	collectormetricsv1.RegisterMetricsServiceServer(s.srv, &otlpMetricsServiceServer{
		state:               s.state,
		defaultCollector:    s.defaultCollector,
		maxEventsPerRequest: s.cfg.MaxEventsPerRequest,
	})

	var err error
	s.lis, err = net.Listen("tcp", s.cfg.Port)
	if err != nil {
		return fmt.Errorf("failed to listen on %s: %w", s.cfg.Port, err)
	}

	go func() {
		<-ctx.Done()
		shutdownCtx, cancel := context.WithTimeout(context.Background(), s.gracePeriod())
		defer cancel()
		gracefulStopWithContext(shutdownCtx, s.srv)
	}()

	s.ready.Store(true)
	return s.srv.Serve(s.lis)
}

func unaryRecoveryInterceptor() grpc.UnaryServerInterceptor {
	return func(ctx context.Context, req any, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (resp any, err error) {
		defer func() {
			if r := recover(); r != nil {
				log.Error().
					Str("method", info.FullMethod).
					Interface("panic", r).
					Bytes("stack", debug.Stack()).
					Msg("grpc unary handler panicked")
				err = status.Error(codes.Internal, "internal server error")
			}
		}()
		return handler(ctx, req)
	}
}

func streamRecoveryInterceptor() grpc.StreamServerInterceptor {
	return func(srv any, ss grpc.ServerStream, info *grpc.StreamServerInfo, handler grpc.StreamHandler) (err error) {
		defer func() {
			if r := recover(); r != nil {
				log.Error().
					Str("method", info.FullMethod).
					Interface("panic", r).
					Bytes("stack", debug.Stack()).
					Msg("grpc stream handler panicked")
				err = status.Error(codes.Internal, "internal server error")
			}
		}()
		return handler(srv, ss)
	}
}

func (s *GRPCServer) Stop(ctx context.Context) error {
	s.ready.Store(false)
	if s.srv == nil {
		return nil
	}
	// Honour the caller's deadline. When none is supplied, still bound the
	// graceful stop so an open stream cannot hang shutdown indefinitely.
	if _, ok := ctx.Deadline(); !ok {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, s.gracePeriod())
		defer cancel()
	}
	gracefulStopWithContext(ctx, s.srv)
	return nil
}

// gracefulStopWithContext stops srv gracefully, but falls back to a forced
// Stop when ctx is cancelled or its deadline expires. grpc.Server.GracefulStop
// blocks until every in-flight RPC (including long-lived client streams)
// finishes, so without the fallback a single slow or hung client can block
// shutdown forever and leak the waiting goroutine.
func gracefulStopWithContext(ctx context.Context, srv *grpc.Server) {
	stopped := make(chan struct{})
	go func() {
		srv.GracefulStop()
		close(stopped)
	}()

	select {
	case <-stopped:
	case <-ctx.Done():
		srv.Stop()
	}
}

type collectorSvcServer struct {
	lozav1.UnimplementedCollectorServiceServer
	state State
}

func (s *collectorSvcServer) Health(ctx context.Context, req *lozav1.CollectorStatusRequest) (*lozav1.CollectorStatusResponse, error) {
	if s.state.IsHealthy() {
		return &lozav1.CollectorStatusResponse{Status: "ok"}, nil
	}
	return &lozav1.CollectorStatusResponse{Status: "unhealthy"}, nil
}

func (s *collectorSvcServer) Ready(ctx context.Context, req *lozav1.CollectorStatusRequest) (*lozav1.CollectorStatusResponse, error) {
	if s.state.IsReady() {
		return &lozav1.CollectorStatusResponse{Status: "ready"}, nil
	}
	return &lozav1.CollectorStatusResponse{Status: "not_ready"}, nil
}

type logIngestSvcServer struct {
	lozav1.UnimplementedLogIngestServer
	state            State
	defaultCollector string
}

type lozaIngestSvcServer struct {
	lozav1.UnimplementedLozaIngestServer
	state            State
	defaultCollector string
}

type otlpLogsServiceServer struct {
	collectorlogsv1.UnimplementedLogsServiceServer
	state               State
	defaultCollector    string
	maxEventsPerRequest int
}

func firstGRPCMetadataValue(md metadata.MD, key string) string {
	if vals := md.Get(key); len(vals) > 0 {
		return strings.TrimSpace(vals[0])
	}
	return ""
}

// authorizeGRPCIngest enforces write permissions and collector-grant scope for
// authenticated gRPC ingestion calls and attaches the authorized collector
// scope to ctx so downstream ingestion stamps server-owned fields.
func authorizeGRPCIngest(ctx context.Context, defaultCollector string) (context.Context, error) {
	ac := auth.GetAuthContext(ctx)
	if ac == nil {
		return ctx, nil
	}
	if !auth.HasIngestWritePermission(ac) {
		return ctx, status.Error(codes.PermissionDenied, "insufficient permissions for ingestion")
	}

	md, _ := metadata.FromIncomingContext(ctx)
	collector := firstGRPCMetadataValue(md, "x-loza-collector")
	explicitCollector := collector != ""
	if collector == "" {
		collector = strings.TrimSpace(defaultCollector)
	}
	environment := firstGRPCMetadataValue(md, "x-loza-env")

	if len(ac.CollectorGrants) > 0 || explicitCollector {
		if !ac.AuthorizesCollector(collector, environment, auth.PermEventsWrite) &&
			!ac.AuthorizesCollector(collector, environment, auth.PermLogsWrite) {
			return ctx, status.Error(codes.PermissionDenied, "collector scope not permitted for this key")
		}
		ctx = auth.WithAuthorizedCollector(ctx, collector, environment)
	}
	return ctx, nil
}

type otlpTraceServiceServer struct {
	collectortracev1.UnimplementedTraceServiceServer
	state               State
	defaultCollector    string
	maxEventsPerRequest int
}

type otlpMetricsServiceServer struct {
	collectormetricsv1.UnimplementedMetricsServiceServer
	state               State
	defaultCollector    string
	maxEventsPerRequest int
}

func (s *logIngestSvcServer) Push(ctx context.Context, batch *lozav1.RawEventBatch) (*lozav1.PushResponse, error) {
	return ingestGRPCBatch(ctx, s.state, s.defaultCollector, batch)
}

func (s *lozaIngestSvcServer) Ingest(ctx context.Context, batch *lozav1.RawEventBatch) (*lozav1.PushResponse, error) {
	return ingestGRPCBatch(ctx, s.state, s.defaultCollector, batch)
}

func (s *lozaIngestSvcServer) IngestStream(stream lozav1.LozaIngest_IngestStreamServer) error {
	ctx, err := authorizeGRPCIngest(stream.Context(), s.defaultCollector)
	if err != nil {
		return err
	}

	var (
		totalAccepted int64
		totalRejected int64
		totalInvalid  int64
		totalDeduped  int64
		acks          []*lozav1.EventAck
	)

	for {
		batch, err := stream.Recv()
		if err != nil {
			if err == io.EOF {
				return stream.SendAndClose(&lozav1.PushResponse{
					Accepted: totalAccepted,
					Rejected: totalRejected,
					Invalid:  totalInvalid,
					Deduped:  totalDeduped,
					Acks:     acks,
				})
			}
			return status.Errorf(codes.Internal, "stream recv failed: %v", err)
		}
		resp, err := ingestGRPCBatch(ctx, s.state, s.defaultCollector, batch)
		if err != nil {
			return err
		}
		totalAccepted += resp.Accepted
		totalRejected += resp.Rejected
		totalInvalid += resp.Invalid
		totalDeduped += resp.Deduped
		acks = append(acks, resp.Acks...)
	}
}

func ingestGRPCBatch(ctx context.Context, state State, defaultCollector string, batch *lozav1.RawEventBatch) (*lozav1.PushResponse, error) {
	var err error
	ctx, err = authorizeGRPCIngest(ctx, defaultCollector)
	if err != nil {
		return nil, err
	}
	if batch == nil || batch.Events == nil {
		return &lozav1.PushResponse{}, nil
	}

	events := make([][]byte, 0, len(batch.Events))
	var invalid int64
	for _, event := range batch.Events {
		if event == nil || event.RawJson == "" {
			invalid++
			continue
		}
		events = append(events, []byte(event.RawJson))
	}

	// Keep the invalid count even when no event survives validation, so callers
	// can tell an empty batch apart from a batch whose events were all dropped.
	resp := &lozav1.PushResponse{Invalid: invalid}
	if len(events) == 0 {
		return resp, nil
	}

	res, err := state.IngestBatch(ctx, events)
	if err != nil {
		if _, ok := status.FromError(err); ok {
			return nil, err
		}
		if ingest.IsThrottledError(err) {
			return nil, status.Error(codes.ResourceExhausted, "ingest rate limit exceeded")
		}
		return nil, status.Errorf(codes.Unavailable, "ingest failed: %v", err)
	}
	if res.Accepted == 0 && res.Rejected > 0 {
		return nil, status.Error(codes.Unavailable, "ingest temporarily unavailable")
	}

	resp.Accepted = int64(res.Accepted)
	resp.Rejected = int64(res.Rejected)
	resp.Invalid += int64(res.Invalid + res.Quarantined)
	resp.Deduped = int64(res.Deduped)
	return resp, nil
}

func otlpGRPCConfig() otlpconv.Config {
	return otlpconv.Config{
		SchemaVersion:  "v1",
		EventVersion:   "v1",
		DefaultService: "otlp",
	}
}

func ingestOTLPGRPC(ctx context.Context, state State, events [][]byte) (int64, error) {
	if len(events) == 0 {
		return 0, nil
	}
	res, err := state.IngestBatch(ctx, events)
	if err != nil {
		if _, ok := status.FromError(err); ok {
			return 0, err
		}
		if ingest.IsThrottledError(err) {
			log.Warn().Err(err).Msg("otlp grpc ingest throttled")
			return 0, status.Error(codes.ResourceExhausted, "OTLP ingestion rate limit exceeded")
		}
	}
	if err != nil || res.Rejected > 0 {
		log.Error().Err(err).Int("accepted", res.Accepted).Int("rejected", res.Rejected).Msg("otlp grpc ingest failed")
		return 0, status.Error(codes.Unavailable, "OTLP ingestion temporarily unavailable")
	}
	nonRetryable := res.Invalid + res.Quarantined
	if res.Accepted == 0 && nonRetryable > 0 {
		return 0, status.Error(codes.InvalidArgument, "all records failed validation")
	}
	return int64(nonRetryable), nil
}

func (s *otlpLogsServiceServer) Export(ctx context.Context, req *collectorlogsv1.ExportLogsServiceRequest) (*collectorlogsv1.ExportLogsServiceResponse, error) {
	ctx, err := authorizeGRPCIngest(ctx, s.defaultCollector)
	if err != nil {
		return nil, err
	}
	count := otlpconv.CountExportLogsRequest(req)
	if s.maxEventsPerRequest > 0 && count > s.maxEventsPerRequest {
		return nil, status.Error(codes.ResourceExhausted, "max events per request exceeded")
	}
	if count == 0 {
		return &collectorlogsv1.ExportLogsServiceResponse{}, nil
	}
	events, err := otlpconv.ConvertExportLogsRequest(req, otlpGRPCConfig())
	if err != nil {
		return nil, status.Error(codes.InvalidArgument, "otlp conversion failed")
	}
	rejected, err := ingestOTLPGRPC(ctx, s.state, events)
	if err != nil {
		return nil, err
	}
	resp := &collectorlogsv1.ExportLogsServiceResponse{}
	if rejected > 0 {
		resp.PartialSuccess = &collectorlogsv1.ExportLogsPartialSuccess{
			RejectedLogRecords: rejected,
			ErrorMessage:       "some log records failed validation",
		}
	}
	return resp, nil
}

func (s *otlpTraceServiceServer) Export(ctx context.Context, req *collectortracev1.ExportTraceServiceRequest) (*collectortracev1.ExportTraceServiceResponse, error) {
	ctx, err := authorizeGRPCIngest(ctx, s.defaultCollector)
	if err != nil {
		return nil, err
	}
	count := otlpconv.CountExportTraceRequest(req)
	if s.maxEventsPerRequest > 0 && count > s.maxEventsPerRequest {
		return nil, status.Error(codes.ResourceExhausted, "max events per request exceeded")
	}
	if count == 0 {
		return &collectortracev1.ExportTraceServiceResponse{}, nil
	}
	events, err := otlpconv.ConvertExportTraceRequest(req, otlpGRPCConfig())
	if err != nil {
		return nil, status.Error(codes.InvalidArgument, "otlp conversion failed")
	}
	rejected, err := ingestOTLPGRPC(ctx, s.state, events)
	if err != nil {
		return nil, err
	}
	resp := &collectortracev1.ExportTraceServiceResponse{}
	if rejected > 0 {
		resp.PartialSuccess = &collectortracev1.ExportTracePartialSuccess{
			RejectedSpans: rejected,
			ErrorMessage:  "some spans failed validation",
		}
	}
	return resp, nil
}

func (s *otlpMetricsServiceServer) Export(ctx context.Context, req *collectormetricsv1.ExportMetricsServiceRequest) (*collectormetricsv1.ExportMetricsServiceResponse, error) {
	ctx, err := authorizeGRPCIngest(ctx, s.defaultCollector)
	if err != nil {
		return nil, err
	}
	count := otlpconv.CountExportMetricsRequest(req)
	if s.maxEventsPerRequest > 0 && count > s.maxEventsPerRequest {
		return nil, status.Error(codes.ResourceExhausted, "max events per request exceeded")
	}
	if count == 0 {
		return &collectormetricsv1.ExportMetricsServiceResponse{}, nil
	}
	events, err := otlpconv.ConvertExportMetricsRequest(req, otlpGRPCConfig())
	if err != nil {
		return nil, status.Error(codes.InvalidArgument, "otlp conversion failed")
	}
	rejected, err := ingestOTLPGRPC(ctx, s.state, events)
	if err != nil {
		return nil, err
	}
	resp := &collectormetricsv1.ExportMetricsServiceResponse{}
	if rejected > 0 {
		resp.PartialSuccess = &collectormetricsv1.ExportMetricsPartialSuccess{
			RejectedDataPoints: rejected,
			ErrorMessage:       "some metric data points failed validation",
		}
	}
	return resp, nil
}

// collectorIngestServer implements the CollectorIngest gRPC service for SDK lightweight connectors.
type collectorIngestServer struct {
	lozav1.UnimplementedCollectorIngestServer
	state            State
	defaultCollector string
}

func (s *collectorIngestServer) Ingest(ctx context.Context, batch *lozav1.IngestBatch) (*lozav1.IngestResponse, error) {
	ctx, err := authorizeGRPCIngest(ctx, s.defaultCollector)
	if err != nil {
		return nil, err
	}
	if batch == nil || len(batch.Events) == 0 {
		return &lozav1.IngestResponse{}, nil
	}

	rawEvents := make([][]byte, 0, len(batch.Events))
	accepted := int64(0)
	rejected := int64(0)
	invalid := int64(0)
	quarantined := int64(0)
	deduped := int64(0)
	acks := make([]*lozav1.EventAck, 0, len(batch.Events))

	for _, event := range batch.Events {
		if event == nil {
			continue
		}
		// Convert proto Event to raw JSON for the collector's existing ingest pipeline
		rawMap, err := eventProtoToMap(event)
		if err != nil {
			invalid++
			acks = append(acks, &lozav1.EventAck{
				EventId: event.EventId,
				Status:  "invalid",
				Reason:  err.Error(),
			})
			continue
		}
		rawJSON, err := json.Marshal(rawMap)
		if err != nil {
			invalid++
			acks = append(acks, &lozav1.EventAck{
				EventId: event.EventId,
				Status:  "invalid",
				Reason:  err.Error(),
			})
			continue
		}
		rawEvents = append(rawEvents, rawJSON)
	}

	if len(rawEvents) > 0 {
		res, err := s.state.IngestBatch(ctx, rawEvents)
		if err != nil {
			if _, ok := status.FromError(err); ok {
				return nil, err
			}
			if ingest.IsThrottledError(err) {
				return nil, status.Error(codes.ResourceExhausted, "ingest rate limit exceeded")
			}
			return nil, status.Error(codes.Unavailable, "ingest temporarily unavailable")
		}
		if res.Accepted == 0 && res.Rejected > 0 {
			return nil, status.Error(codes.Unavailable, "ingest temporarily unavailable")
		}
		accepted = int64(res.Accepted)
		rejected = int64(res.Rejected)
		invalid += int64(res.Invalid)
		quarantined = int64(res.Quarantined)
		deduped = int64(res.Deduped)
	}

	return &lozav1.IngestResponse{
		Accepted:    accepted,
		Rejected:    rejected,
		Invalid:     invalid,
		Quarantined: quarantined,
		Deduped:     deduped,
		Acks:        acks,
	}, nil
}

func (s *collectorIngestServer) IngestStream(stream lozav1.CollectorIngest_IngestStreamServer) error {
	ctx, err := authorizeGRPCIngest(stream.Context(), s.defaultCollector)
	if err != nil {
		return err
	}

	var totalAccepted int64
	var totalRejected int64
	var totalInvalid int64
	var totalQuarantined int64
	var totalDeduped int64
	var allAcks []*lozav1.EventAck

	for {
		event, err := stream.Recv()
		if err != nil {
			if err == io.EOF {
				return stream.SendAndClose(&lozav1.IngestResponse{
					Accepted:    totalAccepted,
					Rejected:    totalRejected,
					Invalid:     totalInvalid,
					Quarantined: totalQuarantined,
					Deduped:     totalDeduped,
					Acks:        allAcks,
				})
			}
			return status.Errorf(codes.Internal, "stream recv failed: %v", err)
		}

		batch := &lozav1.IngestBatch{Events: []*lozav1.Event{event}}
		resp, err := s.Ingest(ctx, batch)
		if err != nil {
			return err
		}
		totalAccepted += resp.Accepted
		totalRejected += resp.Rejected
		totalInvalid += resp.Invalid
		totalQuarantined += resp.Quarantined
		totalDeduped += resp.Deduped
		allAcks = append(allAcks, resp.Acks...)
	}
}

func (s *collectorIngestServer) Ping(ctx context.Context, req *lozav1.PingRequest) (*lozav1.PingResponse, error) {
	return &lozav1.PingResponse{
		Status:  "ok",
		Version: version.CollectorVersion(),
	}, nil
}

// eventProtoToMap converts a proto Event message to a map[string]interface{} for JSON serialization.
func eventProtoToMap(event *lozav1.Event) (map[string]interface{}, error) {
	rawMap := make(map[string]interface{})

	if event.EventId != "" {
		rawMap["id"] = event.EventId
		rawMap["event_id"] = event.EventId
	}
	if event.Timestamp != nil {
		rawMap["timestamp"] = event.Timestamp.AsTime().Format(time.RFC3339Nano)
	}
	if event.Service != "" {
		rawMap["service"] = event.Service
	}
	if event.SchemaVersion != "" {
		rawMap["schema_version"] = event.SchemaVersion
	}
	if event.EventVersion != "" {
		rawMap["event_version"] = event.EventVersion
	}
	if event.Version != "" {
		rawMap["version"] = event.Version
	}
	if event.Environment != "" {
		rawMap["environment"] = event.Environment
	}
	if event.Event != "" {
		rawMap["event"] = event.Event
	}
	switch event.Level {
	case lozav1.EventLevel_EVENT_LEVEL_DEBUG:
		rawMap["level"] = "debug"
	case lozav1.EventLevel_EVENT_LEVEL_INFO:
		rawMap["level"] = "info"
	case lozav1.EventLevel_EVENT_LEVEL_WARN:
		rawMap["level"] = "warn"
	case lozav1.EventLevel_EVENT_LEVEL_ERROR:
		rawMap["level"] = "error"
	case lozav1.EventLevel_EVENT_LEVEL_NOTICE:
		rawMap["level"] = "notice"
	case lozav1.EventLevel_EVENT_LEVEL_FATAL:
		rawMap["level"] = "fatal"
	}
	switch event.Outcome {
	case lozav1.EventOutcome_EVENT_OUTCOME_SUCCESS:
		rawMap["outcome"] = "success"
	case lozav1.EventOutcome_EVENT_OUTCOME_ERROR:
		rawMap["outcome"] = "error"
	case lozav1.EventOutcome_EVENT_OUTCOME_PARTIAL:
		rawMap["outcome"] = "partial"
	case lozav1.EventOutcome_EVENT_OUTCOME_ABANDONED:
		rawMap["outcome"] = "abandoned"
	case lozav1.EventOutcome_EVENT_OUTCOME_RETRIED:
		rawMap["outcome"] = "retried"
	case lozav1.EventOutcome_EVENT_OUTCOME_CANCELLED:
		rawMap["outcome"] = "cancelled"
	case lozav1.EventOutcome_EVENT_OUTCOME_TIMEOUT:
		rawMap["outcome"] = "timeout"
	case lozav1.EventOutcome_EVENT_OUTCOME_SKIPPED:
		rawMap["outcome"] = "skipped"
	case lozav1.EventOutcome_EVENT_OUTCOME_REJECTED:
		rawMap["outcome"] = "rejected"
	case lozav1.EventOutcome_EVENT_OUTCOME_QUARANTINED:
		rawMap["outcome"] = "quarantined"
	case lozav1.EventOutcome_EVENT_OUTCOME_UNKNOWN:
		rawMap["outcome"] = "unknown"
	}
	if event.DurationMs != 0 {
		rawMap["duration_ms"] = event.DurationMs
	}
	if event.RequestId != "" {
		rawMap["request_id"] = event.RequestId
	}
	if event.TraceId != "" {
		rawMap["trace_id"] = event.TraceId
	}
	if event.SpanId != "" {
		rawMap["span_id"] = event.SpanId
	}
	if event.TraceFlags != "" {
		rawMap["trace_flags"] = event.TraceFlags
	}
	if event.Release != "" {
		rawMap["release"] = event.Release
	}

	// HTTP context
	if event.Http != nil {
		httpMap := make(map[string]interface{})
		if event.Http.Method != "" {
			httpMap["method"] = event.Http.Method
		}
		if event.Http.Path != "" {
			httpMap["path"] = event.Http.Path
		}
		if event.Http.Route != "" {
			httpMap["route"] = event.Http.Route
		}
		if event.Http.StatusCode != 0 {
			httpMap["status_code"] = event.Http.StatusCode
		}
		if event.Http.ClientIp != "" {
			httpMap["client_ip"] = event.Http.ClientIp
		}
		if event.Http.UserAgent != "" {
			httpMap["user_agent"] = event.Http.UserAgent
		}
		if event.Http.Url != "" {
			httpMap["url"] = event.Http.Url
		}
		if event.Http.Host != "" {
			httpMap["host"] = event.Http.Host
		}
		rawMap["http"] = httpMap
	}

	// Error
	if event.Error != nil {
		errMap := make(map[string]interface{})
		if event.Error.Type != "" {
			errMap["type"] = event.Error.Type
		}
		if event.Error.Message != "" {
			errMap["message"] = event.Error.Message
		}
		if event.Error.Code != "" {
			errMap["code"] = event.Error.Code
		}
		if event.Error.Cause != "" {
			errMap["cause"] = event.Error.Cause
		}
		if event.Error.Stack != "" {
			errMap["stack"] = event.Error.Stack
		}
		rawMap["error"] = errMap
	}

	// User, Tenant, Resource
	if event.User != nil {
		rawMap["user"] = event.User.AsMap()
	}
	if event.Tenant != nil {
		rawMap["tenant"] = event.Tenant.AsMap()
	}
	if event.Resource != nil {
		rawMap["resource"] = event.Resource.AsMap()
	}

	// Attrs
	if event.Attrs != nil {
		rawMap["attrs"] = event.Attrs.AsMap()
	}

	// Errors (repeated)
	if len(event.Errors) > 0 {
		errors := make([]interface{}, 0, len(event.Errors))
		for _, e := range event.Errors {
			errMap := make(map[string]interface{})
			if e.Type != "" {
				errMap["type"] = e.Type
			}
			if e.Message != "" {
				errMap["message"] = e.Message
			}
			if e.Code != "" {
				errMap["code"] = e.Code
			}
			if e.Retriable {
				errMap["retriable"] = true
			}
			if e.Cause != "" {
				errMap["cause"] = e.Cause
			}
			errors = append(errors, errMap)
		}
		rawMap["errors"] = errors
	}

	// Lifecycle: Checkpoints
	if len(event.Checkpoints) > 0 {
		cps := make([]interface{}, 0, len(event.Checkpoints))
		for _, cp := range event.Checkpoints {
			cpMap := map[string]interface{}{"name": cp.Name, "at_ms": cp.AtMs}
			if cp.Attrs != nil {
				cpMap["attrs"] = cp.Attrs.AsMap()
			}
			cps = append(cps, cpMap)
		}
		rawMap["checkpoints"] = cps
	}

	// Lifecycle: Processes
	if len(event.Process) > 0 {
		procs := make([]interface{}, 0, len(event.Process))
		for _, p := range event.Process {
			procMap := map[string]interface{}{
				"step":          p.Step,
				"name":          p.Name,
				"started_at_ms": p.StartedAtMs,
			}
			if p.StatusCode != 0 {
				procMap["status_code"] = p.StatusCode
			}
			if p.EndedAtMs != 0 {
				procMap["ended_at_ms"] = p.EndedAtMs
			}
			if p.DurationMs != 0 {
				procMap["duration_ms"] = p.DurationMs
			}
			if p.Attrs != nil {
				procMap["attrs"] = p.Attrs.AsMap()
			}
			if p.Outcome != "" {
				procMap["outcome"] = p.Outcome
			}
			if p.Error != nil {
				errMap := map[string]interface{}{
					"type":    p.Error.Type,
					"message": p.Error.Message,
				}
				if p.Error.Code != "" {
					errMap["code"] = p.Error.Code
				}
				procMap["error"] = errMap
			}
			procs = append(procs, procMap)
		}
		rawMap["processes"] = procs
	}

	// Lifecycle: Groups
	if len(event.Groups) > 0 {
		grps := make([]interface{}, 0, len(event.Groups))
		for _, g := range event.Groups {
			grpMap := map[string]interface{}{
				"name":          g.Name,
				"started_at_ms": g.StartedAtMs,
			}
			if g.StatusCode != 0 {
				grpMap["status_code"] = g.StatusCode
			}
			if g.EndedAtMs != 0 {
				grpMap["ended_at_ms"] = g.EndedAtMs
			}
			if g.DurationMs != 0 {
				grpMap["duration_ms"] = g.DurationMs
			}
			if g.Attrs != nil {
				grpMap["attrs"] = g.Attrs.AsMap()
			}
			if g.Outcome != "" {
				grpMap["outcome"] = g.Outcome
			}
			if g.Error != nil {
				errMap := map[string]interface{}{
					"type":    g.Error.Type,
					"message": g.Error.Message,
				}
				if g.Error.Code != "" {
					errMap["code"] = g.Error.Code
				}
				grpMap["error"] = errMap
			}
			grps = append(grps, grpMap)
		}
		rawMap["groups"] = grps
	}

	// Lifecycle: Timers
	if len(event.Timers) > 0 {
		timers := make([]interface{}, 0, len(event.Timers))
		for _, t := range event.Timers {
			timerMap := map[string]interface{}{
				"name":        t.Name,
				"duration_ms": t.DurationMs,
			}
			if t.StatusCode != 0 {
				timerMap["status_code"] = t.StatusCode
			}
			if t.Attrs != nil {
				timerMap["attrs"] = t.Attrs.AsMap()
			}
			timers = append(timers, timerMap)
		}
		rawMap["timers"] = timers
	}

	// Lifecycle: Links
	if len(event.Links) > 0 {
		links := make([]interface{}, 0, len(event.Links))
		for _, l := range event.Links {
			linkMap := map[string]interface{}{
				"type":   l.Type,
				"target": l.Target,
			}
			if l.Attrs != nil {
				linkMap["attrs"] = l.Attrs.AsMap()
			}
			links = append(links, linkMap)
		}
		rawMap["links"] = links
	}

	return rawMap, nil
}

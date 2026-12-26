package api

import (
	"context"
	"crypto/tls"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/http"
	"strconv"
	"strings"
	"time"

	lozacortex "github.com/astraive/loza/cortex"
	"github.com/astraive/loza/cortex/internal/alerts"
	"github.com/astraive/loza/cortex/internal/collectorbridge"
	"github.com/astraive/loza/cortex/internal/config"
	"github.com/astraive/loza/cortex/internal/correlation"
	"github.com/astraive/loza/cortex/internal/graph"
	"github.com/astraive/loza/cortex/internal/learner"
	"github.com/astraive/loza/cortex/internal/matcher"
	"github.com/astraive/loza/cortex/internal/metrics"
	"github.com/astraive/loza/cortex/internal/middleware"
	"github.com/astraive/loza/cortex/internal/models"
	"github.com/astraive/loza/cortex/internal/processor"
	"github.com/astraive/loza/cortex/internal/reconstructor"
	"github.com/astraive/loza/cortex/internal/storage"
	"github.com/astraive/loza/cortex/internal/topology"
	"github.com/go-chi/chi/v5"
	httpmiddleware "github.com/go-chi/chi/v5/middleware"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	"github.com/rs/zerolog/log"
)

// cortexVersion is the current version of the cortex service.
var cortexVersion = lozacortex.Version

// defaultMaxBodyBytes is the fallback body size limit when config.MaxBodyBytes is 0.
const defaultMaxBodyBytes = 10 * 1024 * 1024 // 10MB

const (
	defaultIncidentsLimit = 20
	minIncidentsLimit     = 1
	maxIncidentsLimit     = 100
	incidentsListPageSize = 200
	maxIncidentsScan      = 5000
)

type Server struct {
	config         *config.Config
	processor      *processor.EventProcessor
	analyzer       *correlation.Analyzer
	topology       *topology.Resolver
	graph          *graph.Builder
	match          matcher.SignatureService
	remediation    *learner.Learner
	recon          *reconstructor.IncidentReconstructor
	graphql        *GraphQLServer
	storage        storage.Storage
	incidents      storage.IncidentStore
	signatures     storage.SignatureStore
	alertStore     storage.AlertStore
	alertNotifier  *alerts.Notifier
	alertEvaluator *alerts.Evaluator
	alertScheduler *alerts.Scheduler
	alertHub       *wsAlertHub
	wsTickets      *middleware.WebSocketTicketStore
	auth           *middleware.AuthMiddleware
	rateLimit      *middleware.RateLimiter
	ready          bool
}

func NewServer(cfg *config.Config, stor storage.Storage, graphStore ...storage.GraphStore) *Server {
	topology := topology.NewResolver(stor.Topology())
	var sharedGraphStore *graph.VersionedGraphStore
	if len(graphStore) > 0 {
		if versioned, ok := graphStore[0].(*graph.VersionedGraphStore); ok {
			sharedGraphStore = versioned
		} else {
			sharedGraphStore = graph.NewVersionedGraphStore(graphStore[0])
		}
	} else {
		sharedGraphStore = graph.NewVersionedGraphStore(stor.Graph())
	}
	graphBuilder := graph.NewBuilder(sharedGraphStore)
	matching, err := matcher.NewConfiguredSignatureMatcher(stor.Signatures(), cfg.Matcher)
	if err != nil {
		log.Warn().Err(err).Str("mode", cfg.Matcher.Mode).Msg("Matcher mode unavailable, falling back to Go matcher")
		matching = matcher.NewSignatureMatcher(stor.Signatures())
	}
	remediation := learner.NewLearner(stor.Remediations(), stor.Feedback(), stor.Signatures()).
		WithConfig(cfg.Learner.LearningRate, cfg.Learner.FeatureWeightMin, cfg.Learner.FeatureWeightMax)

	recon := reconstructor.NewIncidentReconstructor(graphBuilder, matching, remediation, stor.Incidents()).
		WithConfig(
			cfg.Reconstructor.Fast.MaxDepth, cfg.Reconstructor.Fast.MaxEvents, cfg.Reconstructor.Fast.TimeWindow,
			cfg.Reconstructor.Deep.MaxDepth, cfg.Reconstructor.Deep.MaxEvents, cfg.Reconstructor.Deep.TimeWindow,
			reconstructor.ConfidenceWeights{
				CausalChainBonus:  cfg.Reconstructor.Confidence.CausalChainBonus,
				SymptomBonus:      cfg.Reconstructor.Confidence.SymptomBonus,
				SimilarityWeight:  cfg.Reconstructor.Confidence.SimilarityWeight,
				RemediationWeight: cfg.Reconstructor.Confidence.RemediationWeight,
				MaxConfidence:     cfg.Reconstructor.Confidence.MaxConfidence,
				MinConfidence:     cfg.Reconstructor.Confidence.MinConfidence,
			},
		)

	graphBuilder.WithDefaultMaxDepth(cfg.Reconstructor.Graph.DefaultMaxDepth)

	eventProc := processor.NewConfiguredEventProcessor(stor.Events(), stor.Topology(), sharedGraphStore, cfg.PIIRedaction)
	wsTickets := middleware.NewWebSocketTicketStore(middleware.DefaultWebSocketTicketTTL)
	authMiddleware := middleware.NewAuthMiddleware(cfg.Authentication).WithWebSocketTicketStore(wsTickets)
	graphqlServer := newGraphQLServer(cfg, stor, sharedGraphStore, graphBuilder)

	corrCfg := correlation.FromConfig(
		cfg.Correlation.Enabled,
		cfg.Correlation.AnalysisInterval,
		cfg.Correlation.CoOccurrenceWindow,
		cfg.Correlation.DeploymentAdjacencyWindow,
		cfg.Correlation.MinCoOccurrenceCount,
		cfg.Correlation.ListPageSize,
		cfg.Correlation.MaxEvents,
	)
	analyzer := correlation.NewAnalyzer(corrCfg, stor.Events(), sharedGraphStore)

	var rateLimit *middleware.RateLimiter
	if cfg.RateLimit.Enabled {
		var rlOpts []middleware.RateLimiterOption
		if len(cfg.Server.TrustedProxies) > 0 {
			var cidrs []*net.IPNet
			for _, cidr := range cfg.Server.TrustedProxies {
				_, ipNet, err := net.ParseCIDR(cidr)
				if err != nil {
					log.Fatal().Err(err).Msgf("invalid trusted_proxies CIDR %q", cidr)
				}
				cidrs = append(cidrs, ipNet)
			}
			rlOpts = append(rlOpts, middleware.WithTrustedProxies(cidrs))
		}
		rateLimit = middleware.NewRateLimiter(cfg.RateLimit.PerAPIKeyRPM, cfg.RateLimit.PerIPRPM, rlOpts...)
	}

	alertHub := newWSAlertHub()
	alertStore := stor.Alerts()
	var (
		alertNotifier  *alerts.Notifier
		alertEvaluator *alerts.Evaluator
		alertScheduler *alerts.Scheduler
	)
	if alertStore != nil {
		alertNotifier = alerts.NewNotifier(cfg.Alerts, alertStore)
		var bridgeClient *collectorbridge.Client
		if strings.TrimSpace(cfg.Collector.URL) != "" || strings.TrimSpace(cfg.Collector.DSN) != "" {
			bridgeClient = collectorbridge.NewClient(cfg.Collector)
		}
		alertEvaluator = alerts.NewEvaluator(
			cfg.Alerts,
			alertStore,
			stor.Incidents(),
			alerts.NewBridgeQueryExecutor(bridgeClient),
			alertNotifier,
			alertHub.broadcast,
		)
		alertScheduler = alerts.NewScheduler(cfg.Alerts, alertStore, alertEvaluator)
	}

	s := &Server{
		config:         cfg,
		processor:      eventProc,
		analyzer:       analyzer,
		topology:       topology,
		graph:          graphBuilder,
		match:          matching,
		remediation:    remediation,
		recon:          recon,
		graphql:        graphqlServer,
		storage:        stor,
		incidents:      stor.Incidents(),
		signatures:     stor.Signatures(),
		alertStore:     alertStore,
		alertNotifier:  alertNotifier,
		alertEvaluator: alertEvaluator,
		alertScheduler: alertScheduler,
		alertHub:       alertHub,
		wsTickets:      wsTickets,
		auth:           authMiddleware,
		rateLimit:      rateLimit,
		ready:          true,
	}

	return s
}

// SetAlertQueryExecutor overrides the alert LQL query executor (used in tests).
func (s *Server) SetAlertQueryExecutor(exec alerts.QueryExecutor) {
	if s.alertStore == nil {
		return
	}
	s.alertEvaluator = alerts.NewEvaluator(
		s.config.Alerts,
		s.alertStore,
		s.incidents,
		exec,
		s.alertNotifier,
		s.alertHub.broadcast,
	)
	s.alertScheduler = alerts.NewScheduler(s.config.Alerts, s.alertStore, s.alertEvaluator)
}

// Stop releases background resources owned by the server. It stops the rate
// limiter's cleanup goroutine and ticker if rate limiting is enabled.
func (s *Server) Stop() {
	if s.rateLimit != nil {
		s.rateLimit.Stop()
	}
}

// StartAnalyzer launches the correlation analyzer under ctx and returns a channel
// that is closed once the analyzer has fully stopped. The caller owns ctx and must
// cancel it to trigger graceful shutdown of the analyzer.
func (s *Server) StartAnalyzer(ctx context.Context) <-chan struct{} {
	done := make(chan struct{})
	if s.analyzer == nil || !s.analyzer.Enabled() {
		close(done)
		return done
	}
	go func() {
		defer close(done)
		s.analyzer.Run(ctx)
	}()
	return done
}

// analyzerState reports the correlation analyzer lifecycle state for status checks.
func (s *Server) analyzerState() string {
	if s.analyzer == nil {
		return "not configured"
	}
	return string(s.analyzer.State())
}

// StartAlertScheduler launches the background alert scheduler under ctx and
// returns a channel that closes when the scheduler stops.
func (s *Server) StartAlertScheduler(ctx context.Context) <-chan struct{} {
	done := make(chan struct{})
	if s.alertScheduler == nil || !s.alertScheduler.Enabled() {
		close(done)
		return done
	}
	go func() {
		defer close(done)
		s.alertScheduler.Run(ctx)
	}()
	return done
}

func (s *Server) alertSchedulerState() string {
	if s.alertScheduler == nil {
		return "not configured"
	}
	return string(s.alertScheduler.State())
}

func (s *Server) Router() http.Handler {
	r := chi.NewRouter()

	var allowedOrigins []string
	var allowLocalhost bool
	if s.config != nil {
		allowedOrigins = s.config.Server.AllowedOrigins
		allowLocalhost = s.config.Server.DevAllowLocalhostOrigins
	}
	r.Use(middleware.CORS(allowedOrigins, allowLocalhost))
	r.Use(middleware.SecurityHeaders)
	r.Use(httpmiddleware.RequestID)
	// NOTE: Do not install chi's RealIP middleware here. It unconditionally
	// overwrites r.RemoteAddr from client-controlled X-Forwarded-For / X-Real-IP
	// / True-Client-IP headers with no trust check, which lets clients spoof their
	// address. The rate limiter derives the client IP from the real socket
	// RemoteAddr and only honours proxy headers when the peer is a configured
	// TrustedProxies CIDR (see RateLimiter.extractClientIP). Keeping RealIP here
	// would defeat that guard and poison request logs.
	r.Use(httpmiddleware.Logger)
	r.Use(httpmiddleware.Recoverer)

	bodyLimit := s.config.Server.MaxBodyBytes
	if bodyLimit <= 0 {
		bodyLimit = defaultMaxBodyBytes
	}
	r.Use(bodySizeLimit(bodyLimit))

	// Public endpoints (no auth) -- registered directly on the router before
	// any auth middleware so they are never blocked by authentication.
	r.Get("/healthz", s.Healthz)
	r.Get("/readyz", s.Readyz)
	r.Get("/version", s.Version)
	r.Get("/metrics", promhttp.Handler().ServeHTTP)

	// All protected routes live in a group with auth + rate-limit middleware.
	r.Group(func(rg chi.Router) {
		if s.config.Authentication.Enabled {
			rg.Use(s.auth.Middleware)
		}

		if s.rateLimit != nil {
			rg.Use(s.rateLimit.Middleware)
		}

		// Per-route role checks (pass-through when auth is nil)
		requireWriter := func(next http.Handler) http.Handler { return next }
		requireReader := func(next http.Handler) http.Handler { return next }
		if s.auth != nil {
			requireWriter = s.auth.RequireRole("writer")
			requireReader = s.auth.RequireRole("reader")
		}

		// Ingest endpoints: writer role required
		rg.With(requireWriter).Post("/events", s.IngestEvent)
		rg.With(requireWriter).Post("/events/batch", s.IngestBatch)
		rg.With(requireWriter).Post("/events/jsonl", s.IngestJSONL)

		// Reconstruct & incident listing endpoints: reader role required
		rg.With(requireReader).Get("/incidents", s.ListIncidents)
		rg.With(requireReader).Post("/reconstruct", s.Reconstruct)
		rg.With(requireReader).Post("/incidents/{incident_id}/reconstruct", s.ReconstructIncident)

		// Feedback endpoints: writer role required
		rg.With(requireWriter).Post("/feedback/remediation", s.RecordRemediation)
		rg.With(requireWriter).Post("/feedback/incident", s.RecordIncidentFeedback)

		// Graph endpoints: reader role required
		rg.With(requireReader).Get("/graph/service/{service}", s.ServiceGraph)
		rg.With(requireReader).Get("/graph/incident/{incident_id}", s.IncidentGraph)

		// Alert monitors, history, silences, and notification channels
		rg.With(requireReader).Get("/alerts/monitors", s.ListAlertMonitors)
		rg.With(requireWriter).Post("/alerts/monitors", s.CreateAlertMonitor)
		rg.With(requireReader).Get("/alerts/monitors/{monitor_id}", s.GetAlertMonitor)
		rg.With(requireWriter).Put("/alerts/monitors/{monitor_id}", s.UpdateAlertMonitor)
		rg.With(requireWriter).Delete("/alerts/monitors/{monitor_id}", s.DeleteAlertMonitor)
		rg.With(requireWriter).Post("/alerts/monitors/{monitor_id}/test", s.TestAlertMonitor)
		rg.With(requireWriter).Post("/alerts/monitors/{monitor_id}/silence", s.SilenceAlertMonitor)
		rg.With(requireWriter).Delete("/alerts/monitors/{monitor_id}/silence", s.UnsilenceAlertMonitor)
		rg.With(requireReader).Get("/alerts/monitors/{monitor_id}/history", s.GetAlertMonitorHistory)
		rg.With(requireReader).Get("/alerts/history", s.ListAlertHistory)

		rg.With(requireReader).Get("/alerts/channels", s.ListAlertChannels)
		rg.With(requireWriter).Post("/alerts/channels", s.CreateAlertChannel)
		rg.With(requireWriter).Put("/alerts/channels/{channel_id}", s.UpdateAlertChannel)
		rg.With(requireWriter).Delete("/alerts/channels/{channel_id}", s.DeleteAlertChannel)
		rg.With(requireWriter).Post("/alerts/channels/{channel_id}/test", s.TestAlertChannel)

		// GraphQL and WebSocket: reader role required
		rg.With(requireReader).Handle("/graphql", s.graphql.Handler())
		rg.With(requireReader).Post("/ws/ticket", s.IssueWebSocketTicket)
		rg.With(requireReader).Handle("/ws", s.WebSocketHandler())
	})

	return r
}

func (s *Server) Healthz(w http.ResponseWriter, r *http.Request) {
	w.WriteHeader(http.StatusOK)
	if _, err := w.Write([]byte("OK")); err != nil {
		log.Warn().Err(err).Msg("failed to write healthz response")
	}
}

func (s *Server) Readyz(w http.ResponseWriter, r *http.Request) {
	ready := true
	checks := map[string]string{}

	// Honor the explicit readiness flag so the service can be drained.
	if !s.ready {
		ready = false
		checks["ready"] = "not_ready"
	}

	// Check if graph engine is initialized
	if s.graph == nil {
		ready = false
		checks["graph"] = "not initialized"
	}

	// Check if processor is initialized
	if s.processor == nil {
		ready = false
		checks["processor"] = "not initialized"
	}

	// Report the correlation analyzer and alert scheduler lifecycle states (informational).
	checks["correlation_analyzer"] = s.analyzerState()
	checks["alert_scheduler"] = s.alertSchedulerState()

	// Verify storage is responsive with a lightweight query.
	if s.incidents == nil {
		ready = false
		checks["storage"] = "not initialized"
	} else {
		ctx, cancel := context.WithTimeout(r.Context(), 2*time.Second)
		defer cancel()
		if _, err := s.incidents.List(ctx, 1, 0); err != nil {
			ready = false
			checks["storage"] = "unavailable"
			log.Error().
				Err(err).
				Str("event.name", "cortex.readiness").
				Str("event.kind", "request").
				Str("event.outcome", "error").
				Msg("readiness storage check failed")
		}
	}

	status := "ready"
	code := http.StatusOK
	if !ready {
		status = "not_ready"
		code = http.StatusServiceUnavailable
	}

	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	if err := json.NewEncoder(w).Encode(map[string]any{
		"status": status,
		"checks": checks,
	}); err != nil {
		log.Warn().Err(err).Msg("failed to write readyz response")
	}
}

func (s *Server) Version(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "application/json")
	if err := json.NewEncoder(w).Encode(map[string]string{"version": cortexVersion}); err != nil {
		log.Warn().Err(err).Msg("failed to write version response")
	}
}

func (s *Server) IngestEvent(w http.ResponseWriter, r *http.Request) {
	var event models.Event
	if err := json.NewDecoder(r.Body).Decode(&event); err != nil {
		http.Error(w, "Invalid request body", http.StatusBadRequest)
		return
	}

	if err := s.processor.ProcessEvent(r.Context(), &event); err != nil {
		log.Warn().Err(err).Msg("event ingestion failed")
		writeIngestionError(w, err)
		return
	}

	w.WriteHeader(http.StatusAccepted)
	if err := json.NewEncoder(w).Encode(map[string]string{"status": "accepted"}); err != nil {
		log.Error().Err(err).Msg("failed to encode ingest response")
	}
}

func (s *Server) IngestBatch(w http.ResponseWriter, r *http.Request) {
	var req struct {
		Events []models.Event `json:"events"`
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		http.Error(w, "Invalid request body", http.StatusBadRequest)
		return
	}

	events := make([]*models.Event, len(req.Events))
	for i := range req.Events {
		events[i] = &req.Events[i]
	}

	if err := s.processor.ProcessBatch(r.Context(), events); err != nil {
		log.Error().Err(err).Msg("batch ingestion failed")
		writeIngestionError(w, err)
		return
	}

	w.WriteHeader(http.StatusAccepted)
	if err := json.NewEncoder(w).Encode(map[string]string{"status": "accepted"}); err != nil {
		log.Error().Err(err).Msg("failed to encode ingest response")
	}
}

func (s *Server) IngestJSONL(w http.ResponseWriter, r *http.Request) {
	if err := s.processor.ProcessJSONL(r.Context(), r.Body); err != nil {
		log.Error().Err(err).Msg("JSONL ingestion failed")
		writeIngestionError(w, err)
		return
	}

	w.WriteHeader(http.StatusAccepted)
	if err := json.NewEncoder(w).Encode(map[string]string{"status": "accepted"}); err != nil {
		log.Error().Err(err).Msg("failed to encode ingest response")
	}
}

func writeIngestionError(w http.ResponseWriter, err error) {
	if errors.Is(err, processor.ErrInvalidEvent) {
		http.Error(w, "bad request", http.StatusBadRequest)
		return
	}
	http.Error(w, "internal error", http.StatusInternalServerError)
}

type ListIncidentsResponse struct {
	Incidents []*models.Incident `json:"incidents"`
	Total     int                `json:"total"`
}

type ReconstructRequest struct {
	IncidentID string `json:"incident_id"`
	Mode       string `json:"mode"`
}

func (s *Server) Reconstruct(w http.ResponseWriter, r *http.Request) {
	var req ReconstructRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		http.Error(w, "Invalid request body", http.StatusBadRequest)
		return
	}

	var ctx *models.IncidentContext
	var err error

	if req.Mode == "deep" {
		ctx, err = s.recon.ReconstructDeep(r.Context(), req.IncidentID)
	} else {
		ctx, err = s.recon.ReconstructFast(r.Context(), req.IncidentID)
	}

	if err != nil {
		log.Warn().Err(err).Msg("reconstruct failed")
		writeReconstructError(w, err)
		return
	}

	w.WriteHeader(http.StatusOK)
	if err := json.NewEncoder(w).Encode(ctx); err != nil {
		log.Error().Err(err).Msg("failed to encode reconstruct response")
	}
}

func (s *Server) ReconstructIncident(w http.ResponseWriter, r *http.Request) {
	incidentID := chi.URLParam(r, "incident_id")

	mode := r.URL.Query().Get("mode")
	var ctx *models.IncidentContext
	var err error

	if mode == "deep" {
		ctx, err = s.recon.ReconstructDeep(r.Context(), incidentID)
	} else {
		ctx, err = s.recon.ReconstructFast(r.Context(), incidentID)
	}

	if err != nil {
		log.Warn().Err(err).Str("incident_id", incidentID).Msg("reconstruct incident failed")
		writeReconstructError(w, err)
		return
	}

	w.WriteHeader(http.StatusOK)
	if err := json.NewEncoder(w).Encode(ctx); err != nil {
		log.Error().Err(err).Msg("failed to encode reconstruct response")
	}
}

func parseIncidentsLimit(r *http.Request) (int, error) {
	raw := strings.TrimSpace(r.URL.Query().Get("limit"))
	if raw == "" {
		return defaultIncidentsLimit, nil
	}
	limit, err := strconv.Atoi(raw)
	if err != nil {
		return 0, fmt.Errorf("limit must be an integer")
	}
	if limit < minIncidentsLimit {
		return minIncidentsLimit, nil
	}
	if limit > maxIncidentsLimit {
		return maxIncidentsLimit, nil
	}
	return limit, nil
}

func parseIncidentsOffset(r *http.Request) (int, error) {
	raw := strings.TrimSpace(r.URL.Query().Get("offset"))
	if raw == "" {
		return 0, nil
	}
	offset, err := strconv.Atoi(raw)
	if err != nil {
		return 0, fmt.Errorf("offset must be an integer")
	}
	if offset < 0 {
		return 0, nil
	}
	return offset, nil
}

func (s *Server) ListIncidents(w http.ResponseWriter, r *http.Request) {
	if s.incidents == nil {
		http.Error(w, "incident store unavailable", http.StatusServiceUnavailable)
		return
	}

	limit, err := parseIncidentsLimit(r)
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	offset, err := parseIncidentsOffset(r)
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}

	statusFilter := strings.TrimSpace(r.URL.Query().Get("status"))
	severityFilter := strings.TrimSpace(r.URL.Query().Get("severity"))

	filtered := make([]*models.Incident, 0)
	for scanOffset := 0; scanOffset < maxIncidentsScan; scanOffset += incidentsListPageSize {
		batch, err := s.incidents.List(r.Context(), incidentsListPageSize, scanOffset)
		if err != nil {
			log.Error().Err(err).Msg("failed to list incidents")
			http.Error(w, "internal error", http.StatusInternalServerError)
			return
		}
		for _, inc := range batch {
			if inc == nil {
				continue
			}
			if statusFilter != "" && !strings.EqualFold(inc.Status, statusFilter) {
				continue
			}
			if severityFilter != "" && !strings.EqualFold(inc.Severity, severityFilter) {
				continue
			}
			filtered = append(filtered, inc)
		}
		if len(batch) < incidentsListPageSize {
			break
		}
	}

	total := len(filtered)
	page := make([]*models.Incident, 0)
	if offset < total {
		end := offset + limit
		if end > total {
			end = total
		}
		page = filtered[offset:end]
	}

	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusOK)
	if err := json.NewEncoder(w).Encode(ListIncidentsResponse{
		Incidents: page,
		Total:     total,
	}); err != nil {
		log.Error().Err(err).Msg("failed to encode incidents list response")
	}
}

type remediationFeedbackRequest struct {
	RemediationID string                 `json:"remediation_id"`
	IncidentID    string                 `json:"incident_id"`
	SignatureID   string                 `json:"signature_id,omitempty"`
	Action        string                 `json:"action"`
	Timestamp     time.Time              `json:"timestamp"`
	Operator      string                 `json:"operator,omitempty"`
	Attributes    map[string]interface{} `json:"attributes"`
	// Lozana vote payload fields.
	Vote    *string `json:"vote,omitempty"`
	Comment string  `json:"comment,omitempty"`
}

type incidentFeedbackRequest struct {
	FeedbackID      string    `json:"feedback_id"`
	RemediationID   string    `json:"remediation_id"`
	IncidentID      string    `json:"incident_id"`
	OutcomeCode     int       `json:"outcome_code"`
	OutcomeCategory string    `json:"outcome_category"`
	TimeToResolve   int64     `json:"time_to_resolve_seconds"`
	Timestamp       time.Time `json:"timestamp"`
	Notes           string    `json:"notes,omitempty"`
	// Lozana accuracy payload fields.
	Accurate        *bool  `json:"accurate,omitempty"`
	ActualRootCause string `json:"actual_root_cause,omitempty"`
}

func writeRecordedResponse(w http.ResponseWriter) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusOK)
	if err := json.NewEncoder(w).Encode(map[string]any{
		"status":  "recorded",
		"success": true,
	}); err != nil {
		log.Error().Err(err).Msg("failed to encode feedback response")
	}
}

func (s *Server) RecordRemediation(w http.ResponseWriter, r *http.Request) {
	var req remediationFeedbackRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		http.Error(w, "Invalid request body", http.StatusBadRequest)
		return
	}

	if req.Vote != nil {
		var outcomeCode int
		switch strings.ToLower(strings.TrimSpace(*req.Vote)) {
		case "helpful":
			outcomeCode = http.StatusOK
		case "unhelpful":
			outcomeCode = http.StatusInternalServerError
		default:
			http.Error(w, "vote must be 'helpful' or 'unhelpful'", http.StatusBadRequest)
			return
		}
		if strings.TrimSpace(req.RemediationID) == "" || strings.TrimSpace(req.IncidentID) == "" {
			http.Error(w, "remediation_id and incident_id are required", http.StatusBadRequest)
			return
		}

		feedback := &models.RemediationFeedback{
			RemediationID:   strings.TrimSpace(req.RemediationID),
			IncidentID:      strings.TrimSpace(req.IncidentID),
			OutcomeCode:     outcomeCode,
			OutcomeCategory: models.OutcomeCategory(outcomeCode),
			Timestamp:       req.Timestamp,
			Notes:           req.Comment,
		}
		if err := s.remediation.RecordFeedback(r.Context(), feedback); err != nil {
			log.Error().Err(err).Msg("record remediation vote failed")
			http.Error(w, "internal error", http.StatusInternalServerError)
			return
		}

		writeRecordedResponse(w)
		return
	}

	if strings.TrimSpace(req.RemediationID) == "" || strings.TrimSpace(req.IncidentID) == "" || strings.TrimSpace(req.Action) == "" {
		http.Error(w, "remediation_id, incident_id, and action are required", http.StatusBadRequest)
		return
	}

	remediation := models.Remediation{
		RemediationID: strings.TrimSpace(req.RemediationID),
		IncidentID:    strings.TrimSpace(req.IncidentID),
		SignatureID:   req.SignatureID,
		Action:        strings.TrimSpace(req.Action),
		Timestamp:     req.Timestamp,
		Operator:      req.Operator,
		Attributes:    req.Attributes,
	}

	if err := s.remediation.RecordRemediation(r.Context(), &remediation); err != nil {
		log.Error().Err(err).Msg("record remediation failed")
		http.Error(w, "internal error", http.StatusInternalServerError)
		return
	}

	writeRecordedResponse(w)
}

func (s *Server) RecordIncidentFeedback(w http.ResponseWriter, r *http.Request) {
	var req incidentFeedbackRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		http.Error(w, "Invalid request body", http.StatusBadRequest)
		return
	}

	var feedback models.RemediationFeedback
	if req.Accurate != nil {
		if strings.TrimSpace(req.IncidentID) == "" {
			http.Error(w, "incident_id is required", http.StatusBadRequest)
			return
		}
		outcomeCode := http.StatusOK
		if !*req.Accurate {
			outcomeCode = http.StatusInternalServerError
		}
		notes := strings.TrimSpace(req.Notes)
		if actual := strings.TrimSpace(req.ActualRootCause); actual != "" {
			if notes != "" {
				notes = fmt.Sprintf("%s (actual_root_cause: %s)", notes, actual)
			} else {
				notes = fmt.Sprintf("actual_root_cause: %s", actual)
			}
		}
		feedback = models.RemediationFeedback{
			FeedbackID:      req.FeedbackID,
			RemediationID:   strings.TrimSpace(req.RemediationID),
			IncidentID:      strings.TrimSpace(req.IncidentID),
			OutcomeCode:     outcomeCode,
			OutcomeCategory: models.OutcomeCategory(outcomeCode),
			TimeToResolve:   req.TimeToResolve,
			Timestamp:       req.Timestamp,
			Notes:           notes,
		}
	} else {
		feedback = models.RemediationFeedback{
			FeedbackID:      req.FeedbackID,
			RemediationID:   strings.TrimSpace(req.RemediationID),
			IncidentID:      strings.TrimSpace(req.IncidentID),
			OutcomeCode:     req.OutcomeCode,
			OutcomeCategory: req.OutcomeCategory,
			TimeToResolve:   req.TimeToResolve,
			Timestamp:       req.Timestamp,
			Notes:           req.Notes,
		}
		if err := feedback.Validate(); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		if feedback.IncidentID == "" && feedback.RemediationID == "" {
			http.Error(w, "incident_id or remediation_id is required", http.StatusBadRequest)
			return
		}
	}

	if err := s.remediation.RecordFeedback(r.Context(), &feedback); err != nil {
		log.Error().Err(err).Msg("record incident feedback failed")
		http.Error(w, "internal error", http.StatusInternalServerError)
		return
	}

	writeRecordedResponse(w)
}

func graphLookupStatus(err error) int {
	if errors.Is(err, storage.ErrNotFound) {
		return http.StatusNotFound
	}
	return http.StatusInternalServerError
}

// writeReconstructError reports a missing incident as 404 and any other
// storage/internal failure as 500, matching the graph lookup handlers.
func writeReconstructError(w http.ResponseWriter, err error) {
	if graphLookupStatus(err) == http.StatusNotFound {
		http.Error(w, "not found", http.StatusNotFound)
		return
	}
	http.Error(w, "internal error", http.StatusInternalServerError)
}

func graphDepth(r *http.Request) (int, error) {
	raw := r.URL.Query().Get("depth")
	if raw == "" {
		return defaultGraphDepth, nil
	}
	depth, err := strconv.Atoi(raw)
	if err != nil || depth < 1 {
		return 0, fmt.Errorf("depth must be between 1 and %d", maxGraphDepth)
	}
	// HTTP keeps rejecting out-of-range depths (its documented 400 contract),
	// but the limit itself comes from the shared clampDepth helper.
	if _, overLimit := clampDepth(depth); overLimit {
		metrics.GraphDepthOverLimit.WithLabelValues(depthTransportHTTP).Inc()
		return 0, fmt.Errorf("depth must be between 1 and %d", maxGraphDepth)
	}
	return depth, nil
}

func (s *Server) ServiceGraph(w http.ResponseWriter, r *http.Request) {
	service := chi.URLParam(r, "service")
	depth, err := graphDepth(r)
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}

	graphView, err := s.graph.GetServiceGraph(r.Context(), service, depth)
	if err != nil {
		if graphLookupStatus(err) == http.StatusNotFound {
			http.Error(w, "not found", http.StatusNotFound)
			return
		}
		log.Error().
			Err(err).
			Str("event.name", "cortex.service_graph").
			Str("event.kind", "request").
			Str("event.outcome", "error").
			Str("service", service).
			Msg("service graph lookup failed")
		http.Error(w, "internal error", http.StatusInternalServerError)
		return
	}

	w.WriteHeader(http.StatusOK)
	if err := json.NewEncoder(w).Encode(graphView); err != nil {
		log.Error().Err(err).Msg("failed to encode graph response")
	}
}

func (s *Server) IncidentGraph(w http.ResponseWriter, r *http.Request) {
	incidentID := chi.URLParam(r, "incident_id")
	depth, err := graphDepth(r)
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}

	graphView, err := s.graph.GetIncidentGraph(r.Context(), incidentID, depth)
	if err != nil {
		if graphLookupStatus(err) == http.StatusNotFound {
			http.Error(w, "not found", http.StatusNotFound)
			return
		}
		log.Error().
			Err(err).
			Str("event.name", "cortex.incident_graph").
			Str("event.kind", "request").
			Str("event.outcome", "error").
			Str("incident.id", incidentID).
			Msg("incident graph lookup failed")
		http.Error(w, "internal error", http.StatusInternalServerError)
		return
	}

	w.WriteHeader(http.StatusOK)
	if err := json.NewEncoder(w).Encode(graphView); err != nil {
		log.Error().Err(err).Msg("failed to encode graph response")
	}
}

func (s *Server) Start(addr string) error {
	log.Info().Str("addr", addr).Msg("Starting Cortex server")

	// Start correlation analyzer as background goroutine
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	if s.analyzer != nil {
		go s.analyzer.Run(ctx)
	}

	srv := &http.Server{
		Addr:         addr,
		Handler:      s.Router(),
		ReadTimeout:  30 * time.Second,
		WriteTimeout: 30 * time.Second,
	}

	var tlsCfg *tls.Config
	if s.config != nil {
		var err error
		tlsCfg, err = config.BuildTLSConfig(s.config.TLS)
		if err != nil {
			return err
		}
	}
	srv.TLSConfig = tlsCfg
	if tlsCfg != nil {
		// The certificate chain is preloaded into TLSConfig, so ServeTLS uses
		// the in-memory certificates and enforces the configured TLS settings.
		return srv.ListenAndServeTLS("", "")
	}
	if s.config != nil && s.config.TLS.Enabled {
		return srv.ListenAndServeTLS(s.config.TLS.CertFile, s.config.TLS.KeyFile)
	}
	return srv.ListenAndServe()
}

func StartServer(cfg *config.Config, stor storage.Storage) error {
	srv := NewServer(cfg, stor)
	defer srv.Stop()
	addr := fmt.Sprintf("%s:%d", cfg.Server.Host, cfg.Server.Port)
	return srv.Start(addr)
}

func bodySizeLimit(maxBytes int64) func(http.Handler) http.Handler {
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.Body != nil {
				r.Body = http.MaxBytesReader(w, r.Body, maxBytes)
			}
			next.ServeHTTP(w, r)
		})
	}
}

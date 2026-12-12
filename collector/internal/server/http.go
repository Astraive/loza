package server

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"sync"
	"sync/atomic"
	"time"

	"github.com/astraive/loza/collector/internal/ingest"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	"github.com/rs/zerolog/log"
	"golang.org/x/time/rate"
)

type HTTPServer struct {
	cfg     HTTPConfig
	state   State
	mu      sync.Mutex // guards server
	server  *http.Server
	ready   atomic.Bool
	limiter *rate.Limiter
	done    chan struct{} // closed when Start returns, releasing the shutdown watcher
}

func NewHTTPServer(cfg HTTPConfig, state State) *HTTPServer {
	return &HTTPServer{
		cfg:   cfg,
		state: state,
	}
}

func (s *HTTPServer) Name() string { return "http" }

func (s *HTTPServer) Addr() string { return s.cfg.Addr }

func (s *HTTPServer) IsReady() bool { return s.ready.Load() }

func (s *HTTPServer) Start(ctx context.Context) error {
	if !s.cfg.Enabled {
		return nil
	}

	s.limiter = rate.NewLimiter(rate.Inf, 0)
	if s.cfg.RateLimitEnabled {
		s.limiter = rate.NewLimiter(rate.Limit(s.cfg.RateLimitRPS), s.cfg.RateLimitBurst)
	}

	mux := http.NewServeMux()
	if s.cfg.IngestPath != "" {
		mux.HandleFunc("POST "+s.cfg.IngestPath, s.handleIngest)
	}
	if s.cfg.HealthPath != "" {
		mux.HandleFunc("GET "+s.cfg.HealthPath, s.handleHealth)
	}
	if s.cfg.ReadyPath != "" {
		mux.HandleFunc("GET "+s.cfg.ReadyPath, s.handleReady)
	}
	if s.cfg.MetricsEnabled && s.cfg.MetricsPath != "" {
		mux.Handle(s.cfg.MetricsPath, promhttp.Handler())
	}

	maxHeaderBytes := 1 << 20
	if s.cfg.MaxHeaderBytes > 0 {
		maxHeaderBytes = int(s.cfg.MaxHeaderBytes)
	}

	readTimeout := 30 * time.Second
	if s.cfg.ReadTimeout > 0 {
		readTimeout = s.cfg.ReadTimeout
	}
	writeTimeout := 60 * time.Second
	if s.cfg.WriteTimeout > 0 {
		writeTimeout = s.cfg.WriteTimeout
	}

	srv := &http.Server{
		Addr:              s.cfg.Addr,
		Handler:           mux,
		ReadHeaderTimeout: s.cfg.ReadHeaderTimeout,
		ReadTimeout:       readTimeout,
		WriteTimeout:      writeTimeout,
		MaxHeaderBytes:    maxHeaderBytes,
		IdleTimeout:       s.cfg.IdleTimeout,
	}

	done := make(chan struct{})
	s.mu.Lock()
	s.server = srv
	s.done = done
	s.mu.Unlock()
	// Always release the shutdown watcher when Start returns, including when
	// ListenAndServe fails immediately (e.g. the address is already in use).
	defer close(done)

	go func() {
		select {
		case <-ctx.Done():
			shutdownCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			_ = srv.Shutdown(shutdownCtx)
		case <-done:
			// Start has returned; the watcher must not outlive the server.
		}
	}()

	s.ready.Store(true)
	return srv.ListenAndServe()
}

func (s *HTTPServer) Stop(ctx context.Context) error {
	s.ready.Store(false)
	s.mu.Lock()
	srv := s.server
	s.mu.Unlock()
	if srv == nil {
		return nil
	}
	return srv.Shutdown(ctx)
}

func (s *HTTPServer) handleIngest(w http.ResponseWriter, r *http.Request) {
	if s.cfg.AuthEnabled && !authorizedCredential(s.cfg, r.Header.Get(s.cfg.AuthHeader)) {
		http.Error(w, "Unauthorized", http.StatusUnauthorized)
		return
	}

	if s.cfg.RateLimitEnabled && !s.limiter.Allow() {
		http.Error(w, "Rate Limited", http.StatusTooManyRequests)
		return
	}

	if r.ContentLength > s.cfg.MaxBodyBytes && s.cfg.MaxBodyBytes > 0 {
		http.Error(w, "Payload Too Large", http.StatusRequestEntityTooLarge)
		return
	}

	events, err := parseNDJSONEvents(r.Body, s.cfg.MaxBodyBytes)
	if err != nil {
		if errors.Is(err, errPayloadTooLarge) {
			http.Error(w, "Payload Too Large", http.StatusRequestEntityTooLarge)
			return
		}
		// Any other read error (for example a truncated body) is a bad
		// request, not a payload-size violation.
		log.Error().Err(err).Msg("invalid ingest payload")
		http.Error(w, "Bad Request", http.StatusBadRequest)
		return
	}

	res, err := s.state.IngestBatch(r.Context(), events)
	if err != nil {
		statusCode := http.StatusServiceUnavailable
		errCode := "ingest_unavailable"
		if ingest.IsThrottledError(err) {
			statusCode = http.StatusTooManyRequests
			errCode = "rate_limited"
		}
		log.Error().Err(err).Msg("ingest batch failed")
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(statusCode)
		_ = json.NewEncoder(w).Encode(map[string]any{
			"accepted": res.Accepted,
			"rejected": res.Rejected,
			"invalid":  res.Invalid,
			"error":    errCode,
		})
		return
	}

	statusCode := ingest.HTTPStatus(res, http.StatusOK)
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(statusCode)
	_ = json.NewEncoder(w).Encode(map[string]any{
		"accepted": res.Accepted,
		"rejected": res.Rejected,
		"invalid":  res.Invalid,
	})
}

func (s *HTTPServer) handleHealth(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "application/json")
	if s.state.IsHealthy() {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"status":"ok"}`))
	} else {
		w.WriteHeader(http.StatusServiceUnavailable)
		_, _ = w.Write([]byte(`{"status":"unhealthy"}`))
	}
}

func (s *HTTPServer) handleReady(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "application/json")
	if s.state.IsReady() {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"status":"ready"}`))
	} else {
		w.WriteHeader(http.StatusServiceUnavailable)
		_, _ = w.Write([]byte(`{"status":"not_ready"}`))
	}
}

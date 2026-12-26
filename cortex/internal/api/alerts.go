package api

import (
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/astraive/loza/cortex/internal/alerts"
	"github.com/astraive/loza/cortex/internal/middleware"
	"github.com/astraive/loza/cortex/internal/models"
	"github.com/astraive/loza/cortex/internal/storage"
	"github.com/go-chi/chi/v5"
)

func generateAlertResourceID(prefix string) string {
	var b [6]byte
	if _, err := rand.Read(b[:]); err != nil {
		return fmt.Sprintf("%s-%d", prefix, time.Now().UnixNano())
	}
	return fmt.Sprintf("%s-%s", prefix, hex.EncodeToString(b[:]))
}

func writeJSON(w http.ResponseWriter, status int, payload any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(payload)
}

func (s *Server) requireAlertStore(w http.ResponseWriter) storage.AlertStore {
	if s.alertStore == nil {
		http.Error(w, "alert storage unavailable", http.StatusServiceUnavailable)
		return nil
	}
	return s.alertStore
}

func (s *Server) ListAlertMonitors(w http.ResponseWriter, r *http.Request) {
	store := s.requireAlertStore(w)
	if store == nil {
		return
	}
	monitors, err := store.ListMonitors(r.Context())
	if err != nil {
		http.Error(w, "failed to list alert monitors", http.StatusInternalServerError)
		return
	}
	now := time.Now().UTC()
	for _, m := range monitors {
		if m.SilencedUntil != nil && !m.SilencedUntil.After(now) {
			m.SilencedUntil = nil
		}
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"monitors": monitors,
		"total":    len(monitors),
	})
}

func (s *Server) GetAlertMonitor(w http.ResponseWriter, r *http.Request) {
	store := s.requireAlertStore(w)
	if store == nil {
		return
	}
	id := chi.URLParam(r, "monitor_id")
	m, err := store.GetMonitor(r.Context(), id)
	if errors.Is(err, storage.ErrNotFound) {
		http.Error(w, "monitor not found", http.StatusNotFound)
		return
	}
	if err != nil {
		http.Error(w, "failed to get monitor", http.StatusInternalServerError)
		return
	}
	writeJSON(w, http.StatusOK, m)
}

func (s *Server) CreateAlertMonitor(w http.ResponseWriter, r *http.Request) {
	store := s.requireAlertStore(w)
	if store == nil {
		return
	}
	var m models.AlertMonitor
	if err := json.NewDecoder(r.Body).Decode(&m); err != nil {
		http.Error(w, "invalid request body", http.StatusBadRequest)
		return
	}
	if strings.TrimSpace(m.ID) == "" {
		m.ID = generateAlertResourceID("mon")
	}
	m.State = models.AlertStatePending
	if err := m.Validate(); err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	if err := store.SaveMonitor(r.Context(), &m); err != nil {
		http.Error(w, "failed to save monitor", http.StatusInternalServerError)
		return
	}
	s.broadcastAlertEvent(map[string]any{"event": "monitor_created", "monitor": &m})
	writeJSON(w, http.StatusCreated, &m)
}

func (s *Server) UpdateAlertMonitor(w http.ResponseWriter, r *http.Request) {
	store := s.requireAlertStore(w)
	if store == nil {
		return
	}
	id := chi.URLParam(r, "monitor_id")
	existing, err := store.GetMonitor(r.Context(), id)
	if errors.Is(err, storage.ErrNotFound) {
		http.Error(w, "monitor not found", http.StatusNotFound)
		return
	}
	if err != nil {
		http.Error(w, "failed to load monitor", http.StatusInternalServerError)
		return
	}

	var incoming models.AlertMonitor
	if err := json.NewDecoder(r.Body).Decode(&incoming); err != nil {
		http.Error(w, "invalid request body", http.StatusBadRequest)
		return
	}
	incoming.ID = existing.ID
	incoming.CreatedAt = existing.CreatedAt
	// Preserve runtime state unless explicitly unchanged
	incoming.State = existing.State
	incoming.LastValue = existing.LastValue
	incoming.LastEvaluatedAt = existing.LastEvaluatedAt
	incoming.LastTransitionAt = existing.LastTransitionAt
	incoming.LastError = existing.LastError
	incoming.IncidentID = existing.IncidentID
	incoming.SilencedUntil = existing.SilencedUntil

	if err := incoming.Validate(); err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	if err := store.SaveMonitor(r.Context(), &incoming); err != nil {
		http.Error(w, "failed to update monitor", http.StatusInternalServerError)
		return
	}
	s.broadcastAlertEvent(map[string]any{"event": "monitor_updated", "monitor": &incoming})
	writeJSON(w, http.StatusOK, &incoming)
}

func (s *Server) DeleteAlertMonitor(w http.ResponseWriter, r *http.Request) {
	store := s.requireAlertStore(w)
	if store == nil {
		return
	}
	id := chi.URLParam(r, "monitor_id")
	if err := store.DeleteMonitor(r.Context(), id); errors.Is(err, storage.ErrNotFound) {
		http.Error(w, "monitor not found", http.StatusNotFound)
		return
	} else if err != nil {
		http.Error(w, "failed to delete monitor", http.StatusInternalServerError)
		return
	}
	_ = store.DeleteSilencesForMonitor(r.Context(), id)
	s.broadcastAlertEvent(map[string]any{"event": "monitor_deleted", "monitor_id": id})
	writeJSON(w, http.StatusOK, map[string]any{"deleted": true, "id": id})
}

func (s *Server) TestAlertMonitor(w http.ResponseWriter, r *http.Request) {
	store := s.requireAlertStore(w)
	if store == nil {
		return
	}
	if s.alertEvaluator == nil {
		http.Error(w, "alert evaluator unavailable", http.StatusServiceUnavailable)
		return
	}
	id := chi.URLParam(r, "monitor_id")
	m, err := store.GetMonitor(r.Context(), id)
	if errors.Is(err, storage.ErrNotFound) {
		http.Error(w, "monitor not found", http.StatusNotFound)
		return
	}
	if err != nil {
		http.Error(w, "failed to load monitor", http.StatusInternalServerError)
		return
	}
	dryRun := r.URL.Query().Get("record") != "true"
	eval, deliveries := s.alertEvaluator.EvaluateMonitor(r.Context(), m, time.Now().UTC(), dryRun)
	writeJSON(w, http.StatusOK, map[string]any{
		"monitor":    m,
		"evaluation": eval,
		"deliveries": deliveries,
	})
}

type silenceRequest struct {
	DurationMinutes int       `json:"duration_minutes"`
	EndsAt          time.Time `json:"ends_at"`
	Reason          string    `json:"reason"`
}

func (s *Server) SilenceAlertMonitor(w http.ResponseWriter, r *http.Request) {
	store := s.requireAlertStore(w)
	if store == nil {
		return
	}
	id := chi.URLParam(r, "monitor_id")
	m, err := store.GetMonitor(r.Context(), id)
	if errors.Is(err, storage.ErrNotFound) {
		http.Error(w, "monitor not found", http.StatusNotFound)
		return
	}
	if err != nil {
		http.Error(w, "failed to load monitor", http.StatusInternalServerError)
		return
	}

	var req silenceRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		http.Error(w, "invalid request body", http.StatusBadRequest)
		return
	}

	now := time.Now().UTC()
	endsAt := req.EndsAt.UTC()
	if endsAt.IsZero() {
		if req.DurationMinutes <= 0 {
			req.DurationMinutes = 30
		}
		endsAt = now.Add(time.Duration(req.DurationMinutes) * time.Minute)
	}
	if !endsAt.After(now) {
		http.Error(w, "silence end time must be in the future", http.StatusBadRequest)
		return
	}

	createdBy := "operator"
	if auth := middleware.GetAuthResult(r.Context()); auth != nil && auth.KeyName != "" {
		createdBy = auth.KeyName
	}

	sil := &models.AlertSilence{
		ID:        generateAlertResourceID("sil"),
		MonitorID: m.ID,
		Reason:    strings.TrimSpace(req.Reason),
		CreatedBy: createdBy,
		StartsAt:  now,
		EndsAt:    endsAt,
		CreatedAt: now,
	}
	if err := store.SaveSilence(r.Context(), sil); err != nil {
		http.Error(w, "failed to save silence", http.StatusInternalServerError)
		return
	}
	m.SilencedUntil = &endsAt
	_ = store.SaveMonitor(r.Context(), m)
	s.broadcastAlertEvent(map[string]any{"event": "monitor_silenced", "monitor": m, "silence": sil})
	writeJSON(w, http.StatusCreated, map[string]any{"silence": sil, "monitor": m})
}

func (s *Server) UnsilenceAlertMonitor(w http.ResponseWriter, r *http.Request) {
	store := s.requireAlertStore(w)
	if store == nil {
		return
	}
	id := chi.URLParam(r, "monitor_id")
	m, err := store.GetMonitor(r.Context(), id)
	if errors.Is(err, storage.ErrNotFound) {
		http.Error(w, "monitor not found", http.StatusNotFound)
		return
	}
	if err != nil {
		http.Error(w, "failed to load monitor", http.StatusInternalServerError)
		return
	}
	if err := store.DeleteSilencesForMonitor(r.Context(), id); err != nil {
		http.Error(w, "failed to delete silences", http.StatusInternalServerError)
		return
	}
	m.SilencedUntil = nil
	_ = store.SaveMonitor(r.Context(), m)
	s.broadcastAlertEvent(map[string]any{"event": "monitor_unsilenced", "monitor": m})
	writeJSON(w, http.StatusOK, map[string]any{"monitor": m})
}

func (s *Server) GetAlertMonitorHistory(w http.ResponseWriter, r *http.Request) {
	store := s.requireAlertStore(w)
	if store == nil {
		return
	}
	id := chi.URLParam(r, "monitor_id")
	limit := parsePositiveIntQuery(r, "limit", 50, 200)
	offset := parsePositiveIntQuery(r, "offset", 0, 10000)
	onlyTransitions := r.URL.Query().Get("transitions") == "true"

	evals, err := store.ListEvaluations(r.Context(), id, onlyTransitions, limit, offset)
	if err != nil {
		http.Error(w, "failed to list monitor evaluations", http.StatusInternalServerError)
		return
	}
	deliveries, err := store.ListDeliveries(r.Context(), id, limit)
	if err != nil {
		http.Error(w, "failed to list deliveries", http.StatusInternalServerError)
		return
	}
	silences, err := store.ListSilences(r.Context(), id)
	if err != nil {
		http.Error(w, "failed to list silences", http.StatusInternalServerError)
		return
	}

	writeJSON(w, http.StatusOK, map[string]any{
		"evaluations": evals,
		"deliveries":  deliveries,
		"silences":    silences,
	})
}

func (s *Server) ListAlertHistory(w http.ResponseWriter, r *http.Request) {
	store := s.requireAlertStore(w)
	if store == nil {
		return
	}
	limit := parsePositiveIntQuery(r, "limit", 100, 500)
	offset := parsePositiveIntQuery(r, "offset", 0, 10000)
	onlyTransitions := r.URL.Query().Get("transitions") != "false"

	evals, err := store.ListEvaluations(r.Context(), "", onlyTransitions, limit, offset)
	if err != nil {
		http.Error(w, "failed to list alert history", http.StatusInternalServerError)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"evaluations": evals,
		"total":       len(evals),
	})
}

func (s *Server) ListAlertChannels(w http.ResponseWriter, r *http.Request) {
	store := s.requireAlertStore(w)
	if store == nil {
		return
	}
	channels, err := store.ListChannels(r.Context())
	if err != nil {
		http.Error(w, "failed to list notification channels", http.StatusInternalServerError)
		return
	}
	sanitized := make([]*models.NotificationChannel, 0, len(channels))
	for _, ch := range channels {
		sanitized = append(sanitized, ch.Sanitize())
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"channels": sanitized,
		"total":    len(sanitized),
	})
}

func (s *Server) CreateAlertChannel(w http.ResponseWriter, r *http.Request) {
	store := s.requireAlertStore(w)
	if store == nil {
		return
	}
	var ch models.NotificationChannel
	if err := json.NewDecoder(r.Body).Decode(&ch); err != nil {
		http.Error(w, "invalid request body", http.StatusBadRequest)
		return
	}
	if strings.TrimSpace(ch.ID) == "" {
		ch.ID = generateAlertResourceID("ch")
	}
	if err := ch.Validate(); err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	if err := alerts.ValidateChannelDestinations(&ch, s.config.Alerts.AllowPrivateWebhooks); err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	if err := store.SaveChannel(r.Context(), &ch); err != nil {
		http.Error(w, "failed to save notification channel", http.StatusInternalServerError)
		return
	}
	writeJSON(w, http.StatusCreated, ch.Sanitize())
}

func (s *Server) UpdateAlertChannel(w http.ResponseWriter, r *http.Request) {
	store := s.requireAlertStore(w)
	if store == nil {
		return
	}
	id := chi.URLParam(r, "channel_id")
	existing, err := store.GetChannel(r.Context(), id)
	if errors.Is(err, storage.ErrNotFound) {
		http.Error(w, "channel not found", http.StatusNotFound)
		return
	}
	if err != nil {
		http.Error(w, "failed to load channel", http.StatusInternalServerError)
		return
	}

	var ch models.NotificationChannel
	if err := json.NewDecoder(r.Body).Decode(&ch); err != nil {
		http.Error(w, "invalid request body", http.StatusBadRequest)
		return
	}
	ch.ID = existing.ID
	ch.CreatedAt = existing.CreatedAt
	if err := ch.Validate(); err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	ch.MergePreservedSecrets(existing)
	if err := alerts.ValidateChannelDestinations(&ch, s.config.Alerts.AllowPrivateWebhooks); err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	if err := store.SaveChannel(r.Context(), &ch); err != nil {
		http.Error(w, "failed to update notification channel", http.StatusInternalServerError)
		return
	}
	writeJSON(w, http.StatusOK, ch.Sanitize())
}

func (s *Server) DeleteAlertChannel(w http.ResponseWriter, r *http.Request) {
	store := s.requireAlertStore(w)
	if store == nil {
		return
	}
	id := chi.URLParam(r, "channel_id")
	if err := store.DeleteChannel(r.Context(), id); errors.Is(err, storage.ErrNotFound) {
		http.Error(w, "channel not found", http.StatusNotFound)
		return
	} else if err != nil {
		http.Error(w, "failed to delete channel", http.StatusInternalServerError)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"deleted": true, "id": id})
}

func (s *Server) TestAlertChannel(w http.ResponseWriter, r *http.Request) {
	store := s.requireAlertStore(w)
	if store == nil {
		return
	}
	if s.alertNotifier == nil {
		http.Error(w, "alert notifier unavailable", http.StatusServiceUnavailable)
		return
	}
	id := chi.URLParam(r, "channel_id")
	ch, err := store.GetChannel(r.Context(), id)
	if errors.Is(err, storage.ErrNotFound) {
		http.Error(w, "channel not found", http.StatusNotFound)
		return
	}
	if err != nil {
		http.Error(w, "failed to load channel", http.StatusInternalServerError)
		return
	}
	delivery := s.alertNotifier.TestChannel(r.Context(), ch)
	status := http.StatusOK
	if delivery.Status != "delivered" {
		status = http.StatusBadGateway
		delivery.Error = sanitizeTestDeliveryError(delivery)
	}
	writeJSON(w, status, map[string]any{"delivery": delivery})
}

func sanitizeTestDeliveryError(delivery *models.NotificationDelivery) string {
	if delivery == nil {
		return "notification delivery failed"
	}
	switch delivery.Error {
	case "destination blocked by network policy",
		"notification delivery timed out",
		"notification delivery canceled",
		"email delivery failed",
		"notification delivery failed":
		return delivery.Error
	}
	if delivery.HTTPStatus >= 400 {
		return fmt.Sprintf("notification endpoint returned HTTP %d", delivery.HTTPStatus)
	}
	if delivery.ChannelType == "email" {
		return "email delivery failed"
	}
	return "notification delivery failed"
}

func parsePositiveIntQuery(r *http.Request, key string, fallback, maxVal int) int {
	raw := strings.TrimSpace(r.URL.Query().Get(key))
	if raw == "" {
		return fallback
	}
	n, err := strconv.Atoi(raw)
	if err != nil || n < 0 {
		return fallback
	}
	if maxVal > 0 && n > maxVal {
		return maxVal
	}
	return n
}

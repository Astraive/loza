package loki

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"regexp"
	"strings"
	"time"

	"github.com/rs/zerolog/log"

	collectorevent "github.com/astraive/loza/collector/internal/event"
	"github.com/astraive/loza/collector/internal/sinks/internal/bufferedsink"
)

// Config controls Loki sink behavior.
type Config struct {
	URL string
	// TenantID sets X-Scope-OrgID for multi-tenant Loki deployments.
	TenantID string
	// Labels are attached to each pushed Loki stream.
	Labels map[string]string
	// Headers are added to each Loki push request.
	Headers       map[string]string
	BatchSize     int
	FlushInterval time.Duration
	Timeout       time.Duration
	Client        *http.Client

	// OnFlushError, when set, is invoked with any error returned by a
	// background periodic flush. It is never called for errors returned to
	// callers from WriteEvent, Flush, or Close. It is invoked from the sink's
	// background goroutine, so it should return promptly and must not call
	// back into the sink. Use it to surface repeated push failures to
	// monitoring instead of letting them be silently lost.
	OnFlushError func(error)
}

type sink struct {
	cfg   Config
	coord *bufferedsink.Coordinator[lokiEntry]
}

var _ collectorevent.BatchSink = (*sink)(nil)

type lokiEntry struct {
	Timestamp string
	Line      string
}

type lokiPushPayload struct {
	Streams []lokiStream `json:"streams"`
}

type lokiStream struct {
	Stream map[string]string `json:"stream"`
	Values [][]string        `json:"values"`
}

var labelKeyPattern = regexp.MustCompile(`^[a-zA-Z_][a-zA-Z0-9_]*$`)

// New creates a Loki sink.
func New(cfg Config) (collectorevent.Sink, error) {
	cfg.URL = strings.TrimSpace(cfg.URL)
	if cfg.URL == "" {
		return nil, fmt.Errorf("loki: URL is required")
	}
	u, err := url.Parse(cfg.URL)
	if err != nil {
		return nil, fmt.Errorf("loki: invalid URL: %w", err)
	}
	if strings.TrimSpace(u.Scheme) == "" || strings.TrimSpace(u.Host) == "" {
		return nil, fmt.Errorf("loki: URL must include scheme and host")
	}
	if cfg.BatchSize <= 0 {
		cfg.BatchSize = 100
	}
	if cfg.FlushInterval <= 0 {
		cfg.FlushInterval = time.Second
	}
	if cfg.Timeout < 0 {
		return nil, fmt.Errorf("loki: timeout must be >= 0")
	}
	if cfg.Timeout == 0 {
		cfg.Timeout = 5 * time.Second
	}
	if cfg.Client == nil {
		cfg.Client = &http.Client{Timeout: cfg.Timeout}
	}
	cfg.Labels = normalizedLabels(cfg.Labels)
	if len(cfg.Labels) == 0 {
		cfg.Labels = map[string]string{"source": "loza"}
	}
	cfg.Headers = copyStringMap(cfg.Headers)

	s := &sink{
		cfg: cfg,
	}
	coord, err := bufferedsink.New(bufferedsink.Config[lokiEntry]{
		Name:              "loki",
		BatchSize:         cfg.BatchSize,
		FlushInterval:     cfg.FlushInterval,
		FlushTimeout:      3*cfg.Timeout + time.Second,
		CloseMode:         bufferedsink.CloseModeOnceDrop,
		ConcurrentUploads: true,
		Upload:            s.pushBatch,
		OnFlushError:      s.reportFlushError,
	})
	if err != nil {
		return nil, err
	}
	s.coord = coord
	return s, nil
}

func (s *sink) Name() string { return "loki" }

func (s *sink) WriteEvent(ctx context.Context, encoded []byte, ev *collectorevent.Event) error {
	line := strings.TrimSpace(string(encoded))
	if line == "" {
		return fmt.Errorf("loki: empty encoded event")
	}

	ts := time.Now().UTC()
	if ev != nil && !ev.Timestamp.IsZero() {
		ts = ev.Timestamp.UTC()
	}
	entry := lokiEntry{
		Timestamp: fmt.Sprintf("%d", ts.UnixNano()),
		Line:      line,
	}

	return s.coord.Add(ctx, entry)
}

func (s *sink) WriteBatch(ctx context.Context, events [][]byte) error {
	if len(events) == 0 {
		return nil
	}
	entries := make([]lokiEntry, len(events))
	for i, encoded := range events {
		line := strings.TrimSpace(string(encoded))
		if line == "" {
			return fmt.Errorf("loki: empty encoded event")
		}
		entries[i] = lokiEntry{
			Timestamp: fmt.Sprintf("%d", time.Now().UTC().UnixNano()),
			Line:      line,
		}
	}
	return s.coord.AddBatch(ctx, entries)
}

func (s *sink) Flush(ctx context.Context) error { return s.coord.Flush(ctx) }

func (s *sink) Close(ctx context.Context) error { return s.coord.Close(ctx) }

// reportFlushError makes a failed periodic flush observable: it always logs
// the error and, when configured, forwards it to the OnFlushError callback so
// callers can wire it into their own monitoring or metrics.
func (s *sink) reportFlushError(err error) {
	if err == nil {
		return
	}
	log.Error().Err(err).Str("sink", s.Name()).Msg("loki: periodic flush failed")
	if s.cfg.OnFlushError != nil {
		s.cfg.OnFlushError(err)
	}
}

func (s *sink) pushBatch(ctx context.Context, batch []lokiEntry) error {
	if len(batch) == 0 {
		return nil
	}

	var lastErr error
	for attempt := 0; attempt < 3; attempt++ {
		if attempt > 0 {
			timer := time.NewTimer(time.Duration(attempt) * 100 * time.Millisecond)
			select {
			case <-ctx.Done():
				timer.Stop()
				return ctx.Err()
			case <-timer.C:
			}
		}

		err := s.doPushBatch(ctx, batch)
		if err == nil {
			return nil
		}
		lastErr = err

		// Check if context is cancelled
		if ctx.Err() != nil {
			return ctx.Err()
		}
	}
	return fmt.Errorf("loki: push batch failed after 3 attempts: %w", lastErr)
}

func (s *sink) doPushBatch(ctx context.Context, batch []lokiEntry) error {
	values := make([][]string, 0, len(batch))
	for _, entry := range batch {
		values = append(values, []string{entry.Timestamp, entry.Line})
	}

	payload := lokiPushPayload{
		Streams: []lokiStream{
			{
				Stream: copyStringMap(s.cfg.Labels),
				Values: values,
			},
		},
	}
	body, err := json.Marshal(payload)
	if err != nil {
		return fmt.Errorf("loki: marshal payload: %w", err)
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, s.cfg.URL, bytes.NewReader(body))
	if err != nil {
		return fmt.Errorf("loki: create request: %w", err)
	}
	req.Header.Set("Content-Type", "application/json")
	if strings.TrimSpace(s.cfg.TenantID) != "" {
		req.Header.Set("X-Scope-OrgID", s.cfg.TenantID)
	}
	for k, v := range s.cfg.Headers {
		req.Header.Set(k, v)
	}

	resp, err := s.cfg.Client.Do(req)
	if err != nil {
		return fmt.Errorf("loki: push batch: %w", err)
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode >= 300 {
		msg, _ := io.ReadAll(io.LimitReader(resp.Body, 1024))
		if trimmed := strings.TrimSpace(string(msg)); trimmed != "" {
			return fmt.Errorf("loki: unexpected status %d: %s", resp.StatusCode, trimmed)
		}
		return fmt.Errorf("loki: unexpected status %d", resp.StatusCode)
	}
	return nil
}

func normalizedLabels(labels map[string]string) map[string]string {
	out := make(map[string]string, len(labels))
	for k, v := range labels {
		key := strings.TrimSpace(k)
		if !labelKeyPattern.MatchString(key) {
			continue
		}
		out[key] = strings.TrimSpace(v)
	}
	return out
}

func copyStringMap(src map[string]string) map[string]string {
	if len(src) == 0 {
		return nil
	}
	dst := make(map[string]string, len(src))
	for k, v := range src {
		dst[k] = v
	}
	return dst
}

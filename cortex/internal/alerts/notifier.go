package alerts

import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"net"
	"net/http"
	"net/smtp"
	"net/url"
	"strconv"
	"strings"
	"time"

	"github.com/astraive/loza/cortex/internal/config"
	"github.com/astraive/loza/cortex/internal/models"
	"github.com/astraive/loza/cortex/internal/storage"
)

const (
	defaultHTTPTimeout    = 10 * time.Second
	defaultRetryBaseDelay = 200 * time.Millisecond
)

var (
	// ErrBlockedDestination is returned when a webhook/Slack URL resolves to a
	// private, loopback, or link-local IP address and AllowPrivateWebhooks is false.
	ErrBlockedDestination = errors.New("notification destination URL targets a blocked private, loopback, or link-local address")
)

// ValidateDestinationURL checks that rawURL is a valid http/https URL and,
// unless allowPrivate is true, rejects loopback, link-local, private, and
// unspecified hosts/IPs.
func ValidateDestinationURL(rawURL string, allowPrivate bool) error {
	trimmed := strings.TrimSpace(rawURL)
	if trimmed == "" {
		return errors.New("destination URL is required")
	}
	parsed, err := url.Parse(trimmed)
	if err != nil {
		return fmt.Errorf("invalid destination URL: %w", err)
	}
	if parsed.Scheme != "http" && parsed.Scheme != "https" {
		return fmt.Errorf("destination URL must use http or https scheme, got %q", parsed.Scheme)
	}
	host := parsed.Hostname()
	if host == "" {
		return errors.New("destination URL must include a host")
	}
	if allowPrivate {
		return nil
	}
	lowerHost := strings.ToLower(strings.TrimSuffix(host, "."))
	if lowerHost == "localhost" || strings.HasSuffix(lowerHost, ".localhost") || strings.HasSuffix(lowerHost, ".local") {
		return fmt.Errorf("%w: %s", ErrBlockedDestination, host)
	}
	if ip := net.ParseIP(host); ip != nil {
		if isBlockedIP(ip) {
			return fmt.Errorf("%w: %s", ErrBlockedDestination, ip.String())
		}
		return nil
	}
	return nil
}

func isBlockedIP(ip net.IP) bool {
	if ip == nil {
		return true
	}
	if ip.IsLoopback() || ip.IsLinkLocalUnicast() || ip.IsLinkLocalMulticast() || ip.IsPrivate() || ip.IsUnspecified() || ip.IsMulticast() {
		return true
	}
	// Block CGNAT 100.64.0.0/10 (RFC 6598) as well.
	if v4 := ip.To4(); v4 != nil {
		if v4[0] == 100 && v4[1] >= 64 && v4[1] <= 127 {
			return true
		}
	}
	return false
}

// ValidateChannelDestinations checks all URL-bearing fields on a channel for SSRF safety.
func ValidateChannelDestinations(ch *models.NotificationChannel, allowPrivate bool) error {
	if ch == nil {
		return errors.New("channel is nil")
	}
	switch ch.Type {
	case "slack":
		u := channelStringSecretOrConfig(ch, "webhook_url")
		if u == "" {
			u = channelStringSecretOrConfig(ch, "url")
		}
		return ValidateDestinationURL(u, allowPrivate)
	case "webhook":
		u := channelStringSecretOrConfig(ch, "url")
		if u == "" {
			u = channelStringSecretOrConfig(ch, "webhook_url")
		}
		return ValidateDestinationURL(u, allowPrivate)
	case "pagerduty":
		if u := channelStringSecretOrConfig(ch, "events_url"); u != "" {
			if err := ValidateDestinationURL(u, allowPrivate); err != nil {
				return err
			}
		}
		if channelStringSecretOrConfig(ch, "routing_key") == "" {
			return errors.New("pagerduty channel requires routing_key")
		}
		return nil
	case "email":
		if len(channelEmailRecipients(ch)) == 0 {
			return errors.New("email channel requires at least one recipient")
		}
		if _, err := channelSMTPPort(ch); err != nil {
			return err
		}
		return nil
	default:
		return fmt.Errorf("unsupported channel type %q", ch.Type)
	}
}

func channelStringConfig(ch *models.NotificationChannel, key string) string {
	if ch == nil || ch.Config == nil {
		return ""
	}
	if v, ok := ch.Config[key].(string); ok {
		return strings.TrimSpace(v)
	}
	return ""
}

func channelStringSecretOrConfig(ch *models.NotificationChannel, key string) string {
	if ch == nil {
		return ""
	}
	if ch.Secrets != nil {
		if v := strings.TrimSpace(ch.Secrets[key]); v != "" {
			return v
		}
	}
	return channelStringConfig(ch, key)
}

func channelStringSliceConfig(ch *models.NotificationChannel, key string) []string {
	if ch == nil || ch.Config == nil {
		return nil
	}
	switch v := ch.Config[key].(type) {
	case []string:
		out := make([]string, 0, len(v))
		for _, item := range v {
			if t := strings.TrimSpace(item); t != "" {
				out = append(out, t)
			}
		}
		return out
	case []any:
		out := make([]string, 0, len(v))
		for _, item := range v {
			if s, ok := item.(string); ok && strings.TrimSpace(s) != "" {
				out = append(out, strings.TrimSpace(s))
			}
		}
		return out
	case string:
		if strings.TrimSpace(v) == "" {
			return nil
		}
		parts := strings.Split(v, ",")
		out := make([]string, 0, len(parts))
		for _, p := range parts {
			if t := strings.TrimSpace(p); t != "" {
				out = append(out, t)
			}
		}
		return out
	default:
		return nil
	}
}

func channelEmailRecipients(ch *models.NotificationChannel) []string {
	if recipients := channelStringSliceConfig(ch, "recipients"); len(recipients) > 0 {
		return recipients
	}
	return channelStringSliceConfig(ch, "to")
}

func channelSMTPPort(ch *models.NotificationChannel) (string, error) {
	if ch == nil || ch.Config == nil {
		return "587", nil
	}
	raw, exists := ch.Config["smtp_port"]
	if !exists || raw == nil {
		return "587", nil
	}
	switch v := raw.(type) {
	case string:
		trimmed := strings.TrimSpace(v)
		if trimmed == "" {
			return "587", nil
		}
		port, err := strconv.Atoi(trimmed)
		if err != nil || port < 1 || port > 65535 {
			return "", fmt.Errorf("invalid smtp_port %q: must be an integer between 1 and 65535", v)
		}
		return strconv.Itoa(port), nil
	case int:
		if v < 1 || v > 65535 {
			return "", fmt.Errorf("invalid smtp_port %d: must be between 1 and 65535", v)
		}
		return strconv.Itoa(v), nil
	case int64:
		if v < 1 || v > 65535 {
			return "", fmt.Errorf("invalid smtp_port %d: must be between 1 and 65535", v)
		}
		return strconv.FormatInt(v, 10), nil
	case float64:
		if math.IsNaN(v) || math.IsInf(v, 0) || math.Trunc(v) != v || v < 1 || v > 65535 {
			return "", fmt.Errorf("invalid smtp_port %v: must be an integer between 1 and 65535", v)
		}
		return strconv.Itoa(int(v)), nil
	case json.Number:
		port, err := v.Int64()
		if err != nil || port < 1 || port > 65535 {
			return "", fmt.Errorf("invalid smtp_port %q: must be an integer between 1 and 65535", v.String())
		}
		return strconv.FormatInt(port, 10), nil
	default:
		return "", fmt.Errorf("invalid smtp_port: must be a numeric string or integer between 1 and 65535")
	}
}

// Notifier dispatches alert notifications with SSRF guards and bounded retries.
type Notifier struct {
	cfg            config.AlertsConfig
	store          storage.AlertStore
	httpClient     *http.Client
	retryBaseDelay time.Duration
}

// NewNotifier creates a Notifier configured with SSRF-protected transport.
func NewNotifier(cfg config.AlertsConfig, store storage.AlertStore) *Notifier {
	if cfg.MaxRetries <= 0 {
		cfg.MaxRetries = 3
	}
	dialer := &net.Dialer{Timeout: 5 * time.Second, KeepAlive: 30 * time.Second}
	transport := http.DefaultTransport.(*http.Transport).Clone()
	transport.DialContext = func(ctx context.Context, network, addr string) (net.Conn, error) {
		if !cfg.AllowPrivateWebhooks {
			host, port, err := net.SplitHostPort(addr)
			if err != nil {
				return nil, err
			}
			ips, err := net.DefaultResolver.LookupIPAddr(ctx, host)
			if err != nil {
				return nil, err
			}
			for _, ipAddr := range ips {
				if isBlockedIP(ipAddr.IP) {
					return nil, fmt.Errorf("%w: %s resolved to %s", ErrBlockedDestination, host, ipAddr.IP.String())
				}
			}
			if len(ips) > 0 {
				addr = net.JoinHostPort(ips[0].IP.String(), port)
			}
		}
		return dialer.DialContext(ctx, network, addr)
	}

	return &Notifier{
		cfg:   cfg,
		store: store,
		httpClient: &http.Client{
			Transport: transport,
			Timeout:   defaultHTTPTimeout,
		},
		retryBaseDelay: defaultRetryBaseDelay,
	}
}

// NotificationEvent describes a firing, resolved, or test alert notification.
type NotificationEvent struct {
	EventType    string
	Monitor      *models.AlertMonitor
	Evaluation   *models.AlertEvaluation
	MeasuredText string
	Summary      string
}

// Dispatch delivers an event to all enabled channels attached to the monitor.
func (n *Notifier) Dispatch(ctx context.Context, event NotificationEvent) []*models.NotificationDelivery {
	if event.Monitor == nil || len(event.Monitor.ChannelIDs) == 0 || n.store == nil {
		return nil
	}
	deliveries := make([]*models.NotificationDelivery, 0, len(event.Monitor.ChannelIDs))
	seen := make(map[string]struct{}, len(event.Monitor.ChannelIDs))
	for _, chID := range event.Monitor.ChannelIDs {
		chID = strings.TrimSpace(chID)
		if chID == "" {
			continue
		}
		if _, dup := seen[chID]; dup {
			continue
		}
		seen[chID] = struct{}{}

		ch, err := n.store.GetChannel(ctx, chID)
		if err != nil || ch == nil || !ch.Enabled {
			continue
		}
		delivery := n.DeliverToChannel(ctx, ch, event)
		deliveries = append(deliveries, delivery)
	}
	return deliveries
}

// RecordSuppressed logs suppressed deliveries when a monitor is silenced.
func (n *Notifier) RecordSuppressed(ctx context.Context, event NotificationEvent, reason string) []*models.NotificationDelivery {
	if event.Monitor == nil || len(event.Monitor.ChannelIDs) == 0 || n.store == nil {
		return nil
	}
	deliveries := make([]*models.NotificationDelivery, 0, len(event.Monitor.ChannelIDs))
	for _, chID := range event.Monitor.ChannelIDs {
		ch, err := n.store.GetChannel(ctx, chID)
		if err != nil || ch == nil {
			continue
		}
		evalID := ""
		if event.Evaluation != nil {
			evalID = event.Evaluation.ID
		}
		d := &models.NotificationDelivery{
			ID:           newAlertID("dlv"),
			MonitorID:    event.Monitor.ID,
			EvaluationID: evalID,
			ChannelID:    ch.ID,
			ChannelName:  ch.Name,
			ChannelType:  ch.Type,
			EventType:    event.EventType,
			Status:       "suppressed",
			Attempts:     0,
			Error:        reason,
			DeliveredAt:  time.Now().UTC(),
		}
		_ = n.store.SaveDelivery(ctx, d)
		deliveries = append(deliveries, d)
	}
	return deliveries
}

// TestChannel sends a synthetic test alert to a single channel.
func (n *Notifier) TestChannel(ctx context.Context, ch *models.NotificationChannel) *models.NotificationDelivery {
	val := 142.0
	now := time.Now().UTC()
	syntheticMonitor := &models.AlertMonitor{
		ID:        "test-monitor",
		Name:      "Cortex Alert Engine Test",
		Query:     `from events | where level = "error" | summarize count()`,
		Operator:  ">",
		Threshold: 100,
		Window:    "1m",
		Severity:  "warning",
		State:     models.AlertStateFiring,
		LastValue: &val,
	}
	event := NotificationEvent{
		EventType:    "test",
		Monitor:      syntheticMonitor,
		MeasuredText: "142/min (threshold > 100/min)",
		Summary:      fmt.Sprintf("Test delivery from Loza Cortex to %s (%s) at %s", ch.Name, ch.Type, now.Format(time.RFC3339)),
	}
	return n.DeliverToChannel(ctx, ch, event)
}

// DeliverToChannel sends a notification to one channel with bounded retries and persists the delivery log.
func (n *Notifier) DeliverToChannel(ctx context.Context, ch *models.NotificationChannel, event NotificationEvent) *models.NotificationDelivery {
	evalID := ""
	if event.Evaluation != nil {
		evalID = event.Evaluation.ID
	}
	monitorID := ""
	if event.Monitor != nil {
		monitorID = event.Monitor.ID
	}

	delivery := &models.NotificationDelivery{
		ID:           newAlertID("dlv"),
		MonitorID:    monitorID,
		EvaluationID: evalID,
		ChannelID:    ch.ID,
		ChannelName:  ch.Name,
		ChannelType:  ch.Type,
		EventType:    event.EventType,
		Status:       "failed",
		DeliveredAt:  time.Now().UTC(),
	}

	maxAttempts := n.cfg.MaxRetries
	if maxAttempts < 1 {
		maxAttempts = 1
	}

	var lastErr error
	var lastStatus int
	for attempt := 1; attempt <= maxAttempts; attempt++ {
		delivery.Attempts = attempt
		status, err := n.sendOnce(ctx, ch, event)
		lastStatus = status
		if err == nil {
			delivery.Status = "delivered"
			delivery.HTTPStatus = status
			delivery.Error = ""
			delivery.DeliveredAt = time.Now().UTC()
			if n.store != nil {
				_ = n.store.SaveDelivery(ctx, delivery)
			}
			return delivery
		}
		lastErr = err
		if errors.Is(err, ErrBlockedDestination) || (status >= 400 && status < 500 && status != http.StatusTooManyRequests) {
			break
		}
		if attempt < maxAttempts {
			delay := n.retryBaseDelay * time.Duration(attempt)
			select {
			case <-ctx.Done():
				lastErr = ctx.Err()
				attempt = maxAttempts
			case <-time.After(delay):
			}
		}
	}

	delivery.HTTPStatus = lastStatus
	if lastErr != nil {
		delivery.Error = lastErr.Error()
	}
	delivery.DeliveredAt = time.Now().UTC()
	if n.store != nil {
		_ = n.store.SaveDelivery(ctx, delivery)
	}
	return delivery
}

func (n *Notifier) sendOnce(ctx context.Context, ch *models.NotificationChannel, event NotificationEvent) (int, error) {
	switch ch.Type {
	case "slack":
		return n.sendSlack(ctx, ch, event)
	case "pagerduty":
		return n.sendPagerDuty(ctx, ch, event)
	case "webhook":
		return n.sendWebhook(ctx, ch, event)
	case "email":
		return 0, n.sendEmail(ch, event)
	default:
		return 0, fmt.Errorf("unsupported channel type %q", ch.Type)
	}
}

func (n *Notifier) sendSlack(ctx context.Context, ch *models.NotificationChannel, event NotificationEvent) (int, error) {
	targetURL := channelStringSecretOrConfig(ch, "webhook_url")
	if targetURL == "" {
		targetURL = channelStringSecretOrConfig(ch, "url")
	}
	if err := ValidateDestinationURL(targetURL, n.cfg.AllowPrivateWebhooks); err != nil {
		return 0, err
	}

	color := "#45dfa4"
	switch event.EventType {
	case "firing":
		color = "#ef4444"
	case "test":
		color = "#a78bfa"
	}

	title := fmt.Sprintf("[%s] %s (%s)", strings.ToUpper(event.EventType), event.Monitor.Name, strings.ToUpper(event.Monitor.Severity))
	payload := map[string]any{
		"text": title,
		"attachments": []map[string]any{
			{
				"color": color,
				"title": title,
				"text":  event.Summary,
				"fields": []map[string]any{
					{"title": "Measured", "value": event.MeasuredText, "short": true},
					{"title": "Query", "value": "`" + event.Monitor.Query + "`", "short": false},
				},
			},
		},
	}
	if slackChan := channelStringConfig(ch, "channel"); slackChan != "" {
		payload["channel"] = slackChan
	}

	return n.postJSON(ctx, targetURL, payload, nil)
}

func (n *Notifier) sendPagerDuty(ctx context.Context, ch *models.NotificationChannel, event NotificationEvent) (int, error) {
	routingKey := channelStringSecretOrConfig(ch, "routing_key")
	if routingKey == "" {
		return 0, errors.New("pagerduty routing_key is not configured")
	}
	targetURL := channelStringConfig(ch, "events_url")
	if targetURL == "" {
		targetURL = "https://events.pagerduty.com/v2/enqueue"
	}
	if err := ValidateDestinationURL(targetURL, n.cfg.AllowPrivateWebhooks); err != nil {
		return 0, err
	}

	action := "trigger"
	if event.EventType == "resolved" {
		action = "resolve"
	}
	pdSeverity := "warning"
	severitySource := ""
	if event.Monitor != nil {
		severitySource = strings.ToLower(strings.TrimSpace(event.Monitor.Severity))
	}
	if severitySource == "" {
		severitySource = strings.ToLower(strings.TrimSpace(channelStringConfig(ch, "severity")))
	}
	switch severitySource {
	case "critical", "error", "warning", "info":
		pdSeverity = severitySource
	}

	payload := map[string]any{
		"routing_key":  routingKey,
		"event_action": action,
		"dedup_key":    "loza-cortex-" + event.Monitor.ID,
		"payload": map[string]any{
			"summary":  event.Summary,
			"source":   "loza-cortex",
			"severity": pdSeverity,
			"custom_details": map[string]any{
				"monitor_id":  event.Monitor.ID,
				"query":       event.Monitor.Query,
				"measured":    event.MeasuredText,
				"incident_id": event.Monitor.IncidentID,
			},
		},
	}
	return n.postJSON(ctx, targetURL, payload, nil)
}

func (n *Notifier) sendWebhook(ctx context.Context, ch *models.NotificationChannel, event NotificationEvent) (int, error) {
	targetURL := channelStringSecretOrConfig(ch, "url")
	if targetURL == "" {
		targetURL = channelStringSecretOrConfig(ch, "webhook_url")
	}
	if err := ValidateDestinationURL(targetURL, n.cfg.AllowPrivateWebhooks); err != nil {
		return 0, err
	}

	payload := map[string]any{
		"event_type": event.EventType,
		"summary":    event.Summary,
		"measured":   event.MeasuredText,
		"timestamp":  time.Now().UTC().Format(time.RFC3339),
		"monitor": map[string]any{
			"id":          event.Monitor.ID,
			"name":        event.Monitor.Name,
			"severity":    event.Monitor.Severity,
			"query":       event.Monitor.Query,
			"operator":    event.Monitor.Operator,
			"threshold":   event.Monitor.Threshold,
			"window":      event.Monitor.Window,
			"state":       event.Monitor.State,
			"incident_id": event.Monitor.IncidentID,
		},
	}

	headers := map[string]string{}
	token := channelStringSecretOrConfig(ch, "token")
	if token == "" {
		token = channelStringSecretOrConfig(ch, "bearer_token")
	}
	if token != "" {
		headers["Authorization"] = "Bearer " + token
	}
	if secret := channelStringSecretOrConfig(ch, "secret"); secret != "" {
		if bodyBytes, err := json.Marshal(payload); err == nil {
			mac := hmac.New(sha256.New, []byte(secret))
			_, _ = mac.Write(bodyBytes)
			headers["X-Loza-Signature"] = "sha256=" + hex.EncodeToString(mac.Sum(nil))
		}
	}
	return n.postJSON(ctx, targetURL, payload, headers)
}

func (n *Notifier) sendEmail(ch *models.NotificationChannel, event NotificationEvent) error {
	host := channelStringConfig(ch, "smtp_host")
	if host == "" {
		return errors.New("email channel requires smtp_host")
	}
	port, err := channelSMTPPort(ch)
	if err != nil {
		return err
	}
	from := channelStringConfig(ch, "from")
	if from == "" {
		from = "alerts@loza.local"
	}
	recipients := channelEmailRecipients(ch)
	if len(recipients) == 0 {
		return errors.New("email channel requires recipients")
	}

	var auth smtp.Auth
	user := channelStringConfig(ch, "smtp_user")
	if user == "" {
		user = channelStringConfig(ch, "username")
	}
	if user != "" {
		pass := channelStringSecretOrConfig(ch, "smtp_password")
		if pass == "" {
			pass = channelStringSecretOrConfig(ch, "password")
		}
		auth = smtp.PlainAuth("", user, pass, host)
	}

	subject := fmt.Sprintf("[Loza Alert][%s] %s", strings.ToUpper(event.EventType), event.Monitor.Name)
	msg := fmt.Sprintf("From: %s\r\nTo: %s\r\nSubject: %s\r\n\r\n%s\r\nMeasured: %s\r\nQuery: %s\r\n",
		from, strings.Join(recipients, ", "), subject, event.Summary, event.MeasuredText, event.Monitor.Query)

	return smtp.SendMail(net.JoinHostPort(host, port), auth, from, recipients, []byte(msg))
}

func (n *Notifier) postJSON(ctx context.Context, targetURL string, payload any, headers map[string]string) (int, error) {
	body, err := json.Marshal(payload)
	if err != nil {
		return 0, err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, targetURL, bytes.NewReader(body))
	if err != nil {
		return 0, err
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("User-Agent", "Loza-Cortex-AlertEngine/1.0")
	for k, v := range headers {
		req.Header.Set(k, v)
	}

	resp, err := n.httpClient.Do(req)
	if err != nil {
		return 0, err
	}
	defer resp.Body.Close()
	_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 4096))

	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return resp.StatusCode, fmt.Errorf("notification endpoint returned HTTP %d", resp.StatusCode)
	}
	return resp.StatusCode, nil
}

func newAlertID(prefix string) string {
	var b [6]byte
	if _, err := rand.Read(b[:]); err != nil {
		return fmt.Sprintf("%s-%d", prefix, time.Now().UnixNano())
	}
	return fmt.Sprintf("%s-%s", prefix, hex.EncodeToString(b[:]))
}

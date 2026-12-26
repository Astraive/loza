package alerts

import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"crypto/tls"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"net"
	"net/http"
	"net/mail"
	"net/smtp"
	"net/url"
	"strconv"
	"strings"
	"time"

	"github.com/astraive/loza/cortex/internal/config"
	"github.com/astraive/loza/cortex/internal/models"
	"github.com/astraive/loza/cortex/internal/storage"
	"github.com/rs/zerolog/log"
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
	_, err = validateDestinationHost(host, allowPrivate)
	return err
}

func containsCRLF(s string) bool {
	return strings.ContainsAny(s, "\r\n")
}

func sanitizeHeaderValue(s string) string {
	return strings.NewReplacer("\r", "", "\n", "").Replace(s)
}

func validateDestinationHost(rawHost string, allowPrivate bool) (string, error) {
	if containsCRLF(rawHost) {
		return "", errors.New("destination host must not contain CR or LF characters")
	}
	host := strings.TrimSpace(rawHost)
	if host == "" {
		return "", errors.New("destination host is required")
	}
	if strings.HasPrefix(host, "[") && strings.HasSuffix(host, "]") {
		inner := host[1 : len(host)-1]
		if net.ParseIP(inner) == nil {
			return "", errors.New("invalid destination host")
		}
		host = inner
	}
	if strings.ContainsAny(host, " \t/?#@") {
		return "", errors.New("invalid destination host")
	}
	if strings.Contains(host, ":") && net.ParseIP(host) == nil {
		return "", errors.New("invalid destination host")
	}
	if allowPrivate {
		return host, nil
	}
	lowerHost := strings.ToLower(strings.TrimSuffix(host, "."))
	if lowerHost == "localhost" || strings.HasSuffix(lowerHost, ".localhost") || strings.HasSuffix(lowerHost, ".local") {
		return "", fmt.Errorf("%w: %s", ErrBlockedDestination, host)
	}
	if ip := net.ParseIP(host); ip != nil {
		if isBlockedIP(ip) {
			return "", fmt.Errorf("%w: %s", ErrBlockedDestination, ip.String())
		}
		return host, nil
	}
	return host, nil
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
		_, err := parseAndValidateEmailConfig(ch, allowPrivate)
		return err
	default:
		return fmt.Errorf("unsupported channel type %q", ch.Type)
	}
}

type emailConfig struct {
	host       string
	port       string
	from       string
	recipients []string
}

func validateEmailAddress(raw string) (string, error) {
	if containsCRLF(raw) {
		return "", errors.New("email address must not contain CR or LF characters")
	}
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return "", errors.New("email address is required")
	}
	addr, err := mail.ParseAddress(trimmed)
	if err != nil {
		return "", fmt.Errorf("invalid email address: %w", err)
	}
	if containsCRLF(addr.Address) || strings.TrimSpace(addr.Address) == "" {
		return "", errors.New("invalid email address")
	}
	return addr.Address, nil
}

func parseSMTPPort(raw any) (string, error) {
	if raw == nil {
		return "587", nil
	}
	switch v := raw.(type) {
	case string:
		if containsCRLF(v) {
			return "", errors.New("email channel smtp_port must not contain CR or LF characters")
		}
		trimmed := strings.TrimSpace(v)
		if trimmed == "" {
			return "587", nil
		}
		port, err := strconv.Atoi(trimmed)
		if err != nil || port < 1 || port > 65535 {
			return "", errors.New("email channel smtp_port must be between 1 and 65535")
		}
		return strconv.Itoa(port), nil
	case float64:
		if math.IsNaN(v) || math.IsInf(v, 0) || math.Trunc(v) != v || v < 1 || v > 65535 {
			return "", errors.New("email channel smtp_port must be between 1 and 65535")
		}
		return strconv.Itoa(int(v)), nil
	case int:
		if v < 1 || v > 65535 {
			return "", errors.New("email channel smtp_port must be between 1 and 65535")
		}
		return strconv.Itoa(v), nil
	case int64:
		if v < 1 || v > 65535 {
			return "", errors.New("email channel smtp_port must be between 1 and 65535")
		}
		return strconv.FormatInt(v, 10), nil
	case json.Number:
		port, err := v.Int64()
		if err != nil || port < 1 || port > 65535 {
			return "", errors.New("email channel smtp_port must be between 1 and 65535")
		}
		return strconv.FormatInt(port, 10), nil
	default:
		return "", errors.New("email channel smtp_port must be a valid port number")
	}
}

func parseAndValidateEmailConfig(ch *models.NotificationChannel, allowPrivate bool) (emailConfig, error) {
	if ch == nil || ch.Config == nil {
		return emailConfig{}, errors.New("email channel requires smtp_host")
	}

	rawHost, ok := ch.Config["smtp_host"].(string)
	if !ok || strings.TrimSpace(rawHost) == "" {
		return emailConfig{}, errors.New("email channel requires smtp_host")
	}
	host, err := validateDestinationHost(rawHost, allowPrivate)
	if err != nil {
		return emailConfig{}, err
	}

	port, err := parseSMTPPort(ch.Config["smtp_port"])
	if err != nil {
		return emailConfig{}, err
	}

	from := "alerts@loza.local"
	if rawFrom, exists := ch.Config["from"]; exists && rawFrom != nil {
		fromStr, ok := rawFrom.(string)
		if !ok {
			return emailConfig{}, errors.New("email channel from must be a string")
		}
		if containsCRLF(fromStr) {
			return emailConfig{}, errors.New("email channel from must not contain CR or LF characters")
		}
		if strings.TrimSpace(fromStr) != "" {
			parsedFrom, err := validateEmailAddress(fromStr)
			if err != nil {
				return emailConfig{}, fmt.Errorf("invalid email channel from: %w", err)
			}
			from = parsedFrom
		}
	}

	var validatedTo string
	if rawTo, exists := ch.Config["to"]; exists && rawTo != nil {
		toStr, ok := rawTo.(string)
		if !ok {
			return emailConfig{}, errors.New("email channel to must be a string")
		}
		if containsCRLF(toStr) {
			return emailConfig{}, errors.New("email channel to must not contain CR or LF characters")
		}
		if strings.TrimSpace(toStr) != "" {
			parsedTo, err := validateEmailAddress(toStr)
			if err != nil {
				return emailConfig{}, fmt.Errorf("invalid email channel to: %w", err)
			}
			validatedTo = parsedTo
		}
	}

	var recipients []string
	if rawRecipients, exists := ch.Config["recipients"]; exists && rawRecipients != nil {
		switch v := rawRecipients.(type) {
		case []string:
			for _, item := range v {
				if containsCRLF(item) {
					return emailConfig{}, errors.New("email channel recipients must not contain CR or LF characters")
				}
				if strings.TrimSpace(item) == "" {
					continue
				}
				addr, err := validateEmailAddress(item)
				if err != nil {
					return emailConfig{}, fmt.Errorf("invalid email channel recipient: %w", err)
				}
				recipients = append(recipients, addr)
			}
		case []any:
			for _, item := range v {
				s, ok := item.(string)
				if !ok {
					return emailConfig{}, errors.New("email channel recipients must contain strings")
				}
				if containsCRLF(s) {
					return emailConfig{}, errors.New("email channel recipients must not contain CR or LF characters")
				}
				if strings.TrimSpace(s) == "" {
					continue
				}
				addr, err := validateEmailAddress(s)
				if err != nil {
					return emailConfig{}, fmt.Errorf("invalid email channel recipient: %w", err)
				}
				recipients = append(recipients, addr)
			}
		case string:
			if containsCRLF(v) {
				return emailConfig{}, errors.New("email channel recipients must not contain CR or LF characters")
			}
			for _, part := range strings.Split(v, ",") {
				if strings.TrimSpace(part) == "" {
					continue
				}
				addr, err := validateEmailAddress(part)
				if err != nil {
					return emailConfig{}, fmt.Errorf("invalid email channel recipient: %w", err)
				}
				recipients = append(recipients, addr)
			}
		default:
			return emailConfig{}, errors.New("email channel recipients must be a list of email addresses")
		}
	}

	if len(recipients) == 0 && validatedTo != "" {
		recipients = []string{validatedTo}
	}
	if len(recipients) == 0 {
		return emailConfig{}, errors.New("email channel requires at least one recipient")
	}

	return emailConfig{
		host:       host,
		port:       port,
		from:       from,
		recipients: recipients,
	}, nil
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

// Notifier dispatches alert notifications with SSRF guards and bounded retries.
type Notifier struct {
	cfg            config.AlertsConfig
	store          storage.AlertStore
	httpClient     *http.Client
	dialContext    func(ctx context.Context, network, addr string) (net.Conn, error)
	smtpTimeout    time.Duration
	retryBaseDelay time.Duration
}

// NewNotifier creates a Notifier configured with SSRF-protected transport.
func NewNotifier(cfg config.AlertsConfig, store storage.AlertStore) *Notifier {
	if cfg.MaxRetries <= 0 {
		cfg.MaxRetries = 3
	}
	dialer := &net.Dialer{Timeout: 5 * time.Second, KeepAlive: 30 * time.Second}
	dialContext := func(ctx context.Context, network, addr string) (net.Conn, error) {
		if !cfg.AllowPrivateWebhooks {
			host, port, err := net.SplitHostPort(addr)
			if err != nil {
				return nil, err
			}
			ips, err := net.DefaultResolver.LookupIPAddr(ctx, host)
			if err != nil {
				return nil, err
			}
			if len(ips) == 0 {
				return nil, fmt.Errorf("no IP addresses resolved for %s", host)
			}
			for _, ipAddr := range ips {
				if isBlockedIP(ipAddr.IP) {
					return nil, fmt.Errorf("%w: %s resolved to %s", ErrBlockedDestination, host, ipAddr.IP.String())
				}
			}
			addr = net.JoinHostPort(ips[0].IP.String(), port)
		}
		return dialer.DialContext(ctx, network, addr)
	}
	transport := http.DefaultTransport.(*http.Transport).Clone()
	transport.DialContext = dialContext

	return &Notifier{
		cfg:   cfg,
		store: store,
		httpClient: &http.Client{
			Transport: transport,
			Timeout:   defaultHTTPTimeout,
		},
		dialContext:    dialContext,
		smtpTimeout:    defaultHTTPTimeout,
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
		log.Warn().
			Err(lastErr).
			Str("channel_id", ch.ID).
			Str("channel_type", ch.Type).
			Str("event_type", event.EventType).
			Int("attempts", delivery.Attempts).
			Int("http_status", lastStatus).
			Msg("alert notification delivery failed")
		delivery.Error = SanitizeDeliveryError(ch.Type, lastStatus, lastErr)
	}
	delivery.DeliveredAt = time.Now().UTC()
	if n.store != nil {
		_ = n.store.SaveDelivery(ctx, delivery)
	}
	return delivery
}

// SanitizeDeliveryError maps raw transport or SMTP errors to short, generic
// client-safe messages so internal network details and service banners are not leaked.
func SanitizeDeliveryError(channelType string, httpStatus int, err error) string {
	if err == nil {
		return ""
	}
	if errors.Is(err, ErrBlockedDestination) {
		return "destination blocked by network policy"
	}
	if errors.Is(err, context.DeadlineExceeded) {
		return "notification delivery timed out"
	}
	var netErr net.Error
	if errors.As(err, &netErr) && netErr.Timeout() {
		return "notification delivery timed out"
	}
	if errors.Is(err, context.Canceled) {
		return "notification delivery canceled"
	}
	if httpStatus >= 400 {
		return fmt.Sprintf("notification endpoint returned HTTP %d", httpStatus)
	}
	if channelType == "email" {
		return "email delivery failed"
	}
	return "notification delivery failed"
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
		return 0, n.sendEmail(ctx, ch, event)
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
	switch strings.ToLower(event.Monitor.Severity) {
	case "critical":
		pdSeverity = "critical"
	case "info":
		pdSeverity = "info"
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
	if token := channelStringSecretOrConfig(ch, "token"); token != "" {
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

func (n *Notifier) sendEmail(ctx context.Context, ch *models.NotificationChannel, event NotificationEvent) error {
	emailCfg, err := parseAndValidateEmailConfig(ch, n.cfg.AllowPrivateWebhooks)
	if err != nil {
		return err
	}

	timeout := n.smtpTimeout
	if timeout <= 0 {
		timeout = defaultHTTPTimeout
	}
	attemptCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	dial := n.dialContext
	if dial == nil {
		dial = (&net.Dialer{Timeout: 5 * time.Second, KeepAlive: 30 * time.Second}).DialContext
	}
	conn, err := dial(attemptCtx, "tcp", net.JoinHostPort(emailCfg.host, emailCfg.port))
	if err != nil {
		if attemptCtx.Err() != nil {
			return attemptCtx.Err()
		}
		return err
	}
	if deadline, ok := attemptCtx.Deadline(); ok {
		if err := conn.SetDeadline(deadline); err != nil {
			_ = conn.Close()
			return err
		}
	}

	done := make(chan struct{})
	go func() {
		select {
		case <-attemptCtx.Done():
			_ = conn.Close()
		case <-done:
		}
	}()
	defer func() {
		close(done)
		_ = conn.Close()
	}()

	client, err := smtp.NewClient(conn, emailCfg.host)
	if err != nil {
		if attemptCtx.Err() != nil {
			return attemptCtx.Err()
		}
		return err
	}
	defer func() { _ = client.Close() }()

	if ok, _ := client.Extension("STARTTLS"); ok {
		tlsCfg := &tls.Config{
			ServerName: emailCfg.host,
			MinVersion: tls.VersionTLS12,
		}
		if err := client.StartTLS(tlsCfg); err != nil {
			if attemptCtx.Err() != nil {
				return attemptCtx.Err()
			}
			return err
		}
	}

	if user := channelStringConfig(ch, "smtp_user"); user != "" {
		pass := channelStringSecretOrConfig(ch, "smtp_password")
		if ok, _ := client.Extension("AUTH"); !ok {
			return errors.New("smtp server does not support AUTH")
		}
		auth := smtp.PlainAuth("", user, pass, emailCfg.host)
		if err := client.Auth(auth); err != nil {
			if attemptCtx.Err() != nil {
				return attemptCtx.Err()
			}
			return err
		}
	}

	if err := client.Mail(emailCfg.from); err != nil {
		if attemptCtx.Err() != nil {
			return attemptCtx.Err()
		}
		return err
	}
	for _, rcpt := range emailCfg.recipients {
		if err := client.Rcpt(rcpt); err != nil {
			if attemptCtx.Err() != nil {
				return attemptCtx.Err()
			}
			return err
		}
	}

	wc, err := client.Data()
	if err != nil {
		if attemptCtx.Err() != nil {
			return attemptCtx.Err()
		}
		return err
	}

	monitorName := ""
	monitorQuery := ""
	if event.Monitor != nil {
		monitorName = event.Monitor.Name
		monitorQuery = event.Monitor.Query
	}
	safeFrom := sanitizeHeaderValue(emailCfg.from)
	safeRecipients := make([]string, len(emailCfg.recipients))
	for i, r := range emailCfg.recipients {
		safeRecipients[i] = sanitizeHeaderValue(r)
	}
	subject := sanitizeHeaderValue(fmt.Sprintf("[Loza Alert][%s] %s", strings.ToUpper(event.EventType), monitorName))
	msg := fmt.Sprintf("From: %s\r\nTo: %s\r\nSubject: %s\r\n\r\n%s\r\nMeasured: %s\r\nQuery: %s\r\n",
		safeFrom, strings.Join(safeRecipients, ", "), subject, event.Summary, event.MeasuredText, monitorQuery)

	if _, err := wc.Write([]byte(msg)); err != nil {
		_ = wc.Close()
		if attemptCtx.Err() != nil {
			return attemptCtx.Err()
		}
		return err
	}
	if err := wc.Close(); err != nil {
		if attemptCtx.Err() != nil {
			return attemptCtx.Err()
		}
		return err
	}
	if err := client.Quit(); err != nil {
		if attemptCtx.Err() != nil {
			return attemptCtx.Err()
		}
		return err
	}
	return nil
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

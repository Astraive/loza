package models

import (
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"net"
	"net/url"
	"strconv"
	"strings"
	"time"
)

const (
	AlertStateOK       = "ok"
	AlertStatePending  = "pending"
	AlertStateFiring   = "firing"
	AlertStateResolved = "resolved"
	AlertStateError    = "error"
)

const (
	MaskedSecretPlaceholder   = "••••••••"
	defaultPagerDutyEventsURL = "https://events.pagerduty.com/v2/enqueue"
	defaultSMTPPort           = "587"
)

var (
	validAlertOperators = map[string]bool{
		">": true, ">=": true, "<": true, "<=": true, "=": true, "!=": true,
	}
	validAlertWindows = map[string]bool{
		"1m": true, "5m": true, "10m": true, "15m": true, "1h": true, "24h": true, "none": true,
	}
	validAlertSeverities = map[string]bool{
		"critical": true, "warning": true, "info": true,
	}
	validChannelTypes = map[string]bool{
		"slack": true, "pagerduty": true, "email": true, "webhook": true,
	}
	secretConfigKeys = map[string]bool{
		"webhook_url":   true,
		"routing_key":   true,
		"token":         true,
		"secret":        true,
		"auth_token":    true,
		"password":      true,
		"smtp_password": true,
		"api_key":       true,
		"signing_key":   true,
	}
)

// AlertMonitor defines a scheduled LQL alert rule persisted in Cortex.
type AlertMonitor struct {
	ID                string     `json:"id"`
	Name              string     `json:"name"`
	Description       string     `json:"description"`
	Query             string     `json:"query"`
	Operator          string     `json:"operator"`
	Threshold         float64    `json:"threshold"`
	RecoveryThreshold *float64   `json:"recovery_threshold,omitempty"`
	Window            string     `json:"window"`
	IntervalSeconds   int        `json:"interval_seconds"`
	Severity          string     `json:"severity"`
	Enabled           bool       `json:"enabled"`
	Icon              string     `json:"icon"`
	ChannelIDs        []string   `json:"channel_ids"`
	State             string     `json:"state"`
	LastValue         *float64   `json:"last_value,omitempty"`
	LastEvaluatedAt   *time.Time `json:"last_evaluated_at,omitempty"`
	LastTransitionAt  *time.Time `json:"last_transition_at,omitempty"`
	LastError         string     `json:"last_error,omitempty"`
	IncidentID        string     `json:"incident_id,omitempty"`
	SilencedUntil     *time.Time `json:"silenced_until,omitempty"`
	CreatedAt         time.Time  `json:"created_at"`
	UpdatedAt         time.Time  `json:"updated_at"`
}

func (m *AlertMonitor) Normalize() {
	m.Name = strings.TrimSpace(m.Name)
	m.Description = strings.TrimSpace(m.Description)
	m.Query = strings.TrimSpace(m.Query)
	m.Operator = strings.TrimSpace(m.Operator)
	if m.Operator == "" {
		m.Operator = ">"
	}
	m.Window = strings.TrimSpace(m.Window)
	if m.Window == "" {
		m.Window = "5m"
	}
	if m.IntervalSeconds <= 0 {
		m.IntervalSeconds = 60
	}
	m.Severity = strings.ToLower(strings.TrimSpace(m.Severity))
	if m.Severity == "" {
		m.Severity = "warning"
	}
	m.Icon = strings.TrimSpace(m.Icon)
	if m.Icon == "" {
		m.Icon = "bell"
	}
	if m.State == "" {
		m.State = AlertStatePending
	}
	if m.ChannelIDs == nil {
		m.ChannelIDs = []string{}
	}
}

func (m *AlertMonitor) Validate() error {
	m.Normalize()
	if m.Name == "" {
		return errors.New("monitor name is required")
	}
	if m.Query == "" {
		return errors.New("monitor query is required")
	}
	if !validAlertOperators[m.Operator] {
		return fmt.Errorf("invalid operator %q", m.Operator)
	}
	if math.IsNaN(m.Threshold) || math.IsInf(m.Threshold, 0) {
		return errors.New("threshold must be a finite number")
	}
	if m.RecoveryThreshold != nil && (math.IsNaN(*m.RecoveryThreshold) || math.IsInf(*m.RecoveryThreshold, 0)) {
		return errors.New("recovery_threshold must be a finite number")
	}
	if !validAlertWindows[m.Window] {
		return fmt.Errorf("invalid window %q", m.Window)
	}
	if m.IntervalSeconds < 10 || m.IntervalSeconds > 86400 {
		return errors.New("interval_seconds must be between 10 and 86400")
	}
	if !validAlertSeverities[m.Severity] {
		return fmt.Errorf("invalid severity %q", m.Severity)
	}
	return nil
}

// NotificationChannel represents a configured outbound notification target.
// Secrets are stored write-only and must always be stripped via Sanitize()
// before returning a channel over any API.
type NotificationChannel struct {
	ID         string            `json:"id"`
	Name       string            `json:"name"`
	Type       string            `json:"type"`
	Enabled    bool              `json:"enabled"`
	Config     map[string]any    `json:"config"`
	Secrets    map[string]string `json:"secrets,omitempty"`
	SecretKeys []string          `json:"secret_keys,omitempty"`
	HasSecret  bool              `json:"has_secret"`
	CreatedAt  time.Time         `json:"created_at"`
	UpdatedAt  time.Time         `json:"updated_at"`
}

// IsSecretConfigKey reports whether a channel config key holds a sensitive credential.
func IsSecretConfigKey(key string) bool {
	return secretConfigKeys[strings.ToLower(strings.TrimSpace(key))]
}

// ExtractSecrets moves any secret-bearing keys from Config into Secrets so
// credentials are never stored in the non-secret config blob.
func (c *NotificationChannel) ExtractSecrets() {
	if c.Config == nil {
		c.Config = map[string]any{}
	}
	if c.Secrets == nil {
		c.Secrets = map[string]string{}
	}
	for k, v := range c.Config {
		if !IsSecretConfigKey(k) {
			continue
		}
		if s, ok := v.(string); ok {
			trimmed := strings.TrimSpace(s)
			if trimmed != "" && trimmed != MaskedSecretPlaceholder {
				c.Secrets[k] = trimmed
			}
		}
		delete(c.Config, k)
	}
}

// HasMaskedSecretPlaceholder reports whether any secret key in Config or
// Secrets contains the masked placeholder value. Callers should check this
// before Validate/ExtractSecrets, which strips masked keys from Config.
func (c *NotificationChannel) HasMaskedSecretPlaceholder() bool {
	if c == nil {
		return false
	}
	for _, v := range c.Secrets {
		if strings.TrimSpace(v) == MaskedSecretPlaceholder {
			return true
		}
	}
	for k, v := range c.Config {
		if !IsSecretConfigKey(k) {
			continue
		}
		if s, ok := v.(string); ok && strings.TrimSpace(s) == MaskedSecretPlaceholder {
			return true
		}
	}
	return false
}

// DestinationChanged reports whether this channel update changes the channel
// type or outbound destination endpoint compared to existing.
func (c *NotificationChannel) DestinationChanged(existing *NotificationChannel) bool {
	if c == nil || existing == nil {
		return false
	}
	newType := strings.ToLower(strings.TrimSpace(c.Type))
	oldType := strings.ToLower(strings.TrimSpace(existing.Type))
	if newType != oldType {
		return true
	}

	switch newType {
	case "webhook", "slack":
		newURL := normalizeDestinationURL(c.destinationURLValue("url"))
		oldURL := normalizeDestinationURL(existing.destinationURLValue("url"))
		if newURL != oldURL {
			return true
		}
		newWebhookURL := normalizeDestinationURL(c.destinationURLValue("webhook_url"))
		oldWebhookURL := normalizeDestinationURL(existing.destinationURLValue("webhook_url"))
		if newWebhookURL != "" && newWebhookURL != oldWebhookURL {
			return true
		}
		return false
	case "pagerduty":
		newEventsURL := c.destinationURLValue("events_url")
		if newEventsURL == "" {
			newEventsURL = defaultPagerDutyEventsURL
		}
		oldEventsURL := existing.destinationURLValue("events_url")
		if oldEventsURL == "" {
			oldEventsURL = defaultPagerDutyEventsURL
		}
		return normalizeDestinationURL(newEventsURL) != normalizeDestinationURL(oldEventsURL)
	case "email":
		newHost := strings.ToLower(strings.TrimSpace(c.configStringValue("smtp_host")))
		oldHost := strings.ToLower(strings.TrimSpace(existing.configStringValue("smtp_host")))
		if newHost != oldHost {
			return true
		}
		if c.normalizedSMTPPort() != existing.normalizedSMTPPort() {
			return true
		}
		newUser := strings.TrimSpace(c.configStringValue("smtp_user"))
		oldUser := strings.TrimSpace(existing.configStringValue("smtp_user"))
		return newUser != oldUser
	default:
		return true
	}
}

func (c *NotificationChannel) configStringValue(key string) string {
	if c == nil || c.Config == nil {
		return ""
	}
	if s, ok := c.Config[key].(string); ok {
		return strings.TrimSpace(s)
	}
	return ""
}

func (c *NotificationChannel) destinationURLValue(key string) string {
	if c == nil {
		return ""
	}
	if c.Secrets != nil {
		if v := strings.TrimSpace(c.Secrets[key]); v != "" && v != MaskedSecretPlaceholder {
			return v
		}
	}
	if v := c.configStringValue(key); v != "" && v != MaskedSecretPlaceholder {
		return v
	}
	return ""
}

func (c *NotificationChannel) normalizedSMTPPort() string {
	if c == nil || c.Config == nil {
		return defaultSMTPPort
	}
	raw, ok := c.Config["smtp_port"]
	if !ok || raw == nil {
		return defaultSMTPPort
	}
	switch v := raw.(type) {
	case string:
		trimmed := strings.TrimSpace(v)
		if trimmed == "" || trimmed == "0" {
			return defaultSMTPPort
		}
		return trimmed
	case float64:
		if v == 0 {
			return defaultSMTPPort
		}
		if math.Trunc(v) == v {
			return strconv.FormatInt(int64(v), 10)
		}
		return strconv.FormatFloat(v, 'f', -1, 64)
	case int:
		if v == 0 {
			return defaultSMTPPort
		}
		return strconv.Itoa(v)
	case int64:
		if v == 0 {
			return defaultSMTPPort
		}
		return strconv.FormatInt(v, 10)
	case json.Number:
		trimmed := strings.TrimSpace(v.String())
		if trimmed == "" || trimmed == "0" {
			return defaultSMTPPort
		}
		return trimmed
	default:
		trimmed := strings.TrimSpace(fmt.Sprint(v))
		if trimmed == "" || trimmed == "0" {
			return defaultSMTPPort
		}
		return trimmed
	}
}

func normalizeDestinationURL(raw string) string {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return ""
	}
	parsed, err := url.Parse(trimmed)
	if err != nil {
		return trimmed
	}
	parsed.Scheme = strings.ToLower(parsed.Scheme)
	host := strings.ToLower(parsed.Hostname())
	port := parsed.Port()
	if (parsed.Scheme == "http" && port == "80") || (parsed.Scheme == "https" && port == "443") {
		port = ""
	}
	if port != "" {
		parsed.Host = net.JoinHostPort(host, port)
	} else if strings.Contains(host, ":") {
		parsed.Host = "[" + host + "]"
	} else {
		parsed.Host = host
	}
	return parsed.String()
}

// MergePreservedSecrets copies existing secret values when an update omits
// a secret or sends the masked placeholder.
func (c *NotificationChannel) MergePreservedSecrets(existing *NotificationChannel) {
	if existing == nil || len(existing.Secrets) == 0 {
		return
	}
	if c.Secrets == nil {
		c.Secrets = map[string]string{}
	}
	for k, v := range existing.Secrets {
		incoming, ok := c.Secrets[k]
		if !ok || strings.TrimSpace(incoming) == "" || incoming == MaskedSecretPlaceholder {
			c.Secrets[k] = v
		}
	}
}

// Sanitize returns a deep-copied NotificationChannel safe for API responses:
// plaintext secrets are removed and replaced with HasSecret / SecretKeys / masked markers.
func (c *NotificationChannel) Sanitize() *NotificationChannel {
	if c == nil {
		return nil
	}
	out := &NotificationChannel{
		ID:        c.ID,
		Name:      c.Name,
		Type:      c.Type,
		Enabled:   c.Enabled,
		Config:    make(map[string]any, len(c.Config)),
		HasSecret: len(c.Secrets) > 0,
		CreatedAt: c.CreatedAt,
		UpdatedAt: c.UpdatedAt,
	}
	for k, v := range c.Config {
		if IsSecretConfigKey(k) {
			out.Config[k] = MaskedSecretPlaceholder
			out.HasSecret = true
			continue
		}
		out.Config[k] = v
	}
	if len(c.Secrets) > 0 {
		keys := make([]string, 0, len(c.Secrets))
		for k := range c.Secrets {
			keys = append(keys, k)
			out.Config[k] = MaskedSecretPlaceholder
		}
		out.SecretKeys = keys
	}
	return out
}

func (c *NotificationChannel) Validate() error {
	c.Name = strings.TrimSpace(c.Name)
	c.Type = strings.ToLower(strings.TrimSpace(c.Type))
	c.ExtractSecrets()
	if c.Name == "" {
		return errors.New("channel name is required")
	}
	if !validChannelTypes[c.Type] {
		return fmt.Errorf("invalid channel type %q (must be slack, pagerduty, email, or webhook)", c.Type)
	}
	return nil
}

// AlertSilence mutes outbound notifications for a monitor during [StartsAt, EndsAt].
type AlertSilence struct {
	ID        string    `json:"id"`
	MonitorID string    `json:"monitor_id"`
	Reason    string    `json:"reason,omitempty"`
	CreatedBy string    `json:"created_by,omitempty"`
	StartsAt  time.Time `json:"starts_at"`
	EndsAt    time.Time `json:"ends_at"`
	CreatedAt time.Time `json:"created_at"`
}

// AlertEvaluation records a single scheduled or manual monitor evaluation.
type AlertEvaluation struct {
	ID            string    `json:"id"`
	MonitorID     string    `json:"monitor_id"`
	MonitorName   string    `json:"monitor_name"`
	Severity      string    `json:"severity"`
	State         string    `json:"state"`
	PreviousState string    `json:"previous_state"`
	Transitioned  bool      `json:"transitioned"`
	Value         *float64  `json:"value,omitempty"`
	Threshold     float64   `json:"threshold"`
	DurationMs    int64     `json:"duration_ms"`
	Error         string    `json:"error,omitempty"`
	IncidentID    string    `json:"incident_id,omitempty"`
	Silenced      bool      `json:"silenced"`
	EvaluatedAt   time.Time `json:"evaluated_at"`
}

// NotificationDelivery records an outbound notification attempt or suppression.
type NotificationDelivery struct {
	ID           string    `json:"id"`
	MonitorID    string    `json:"monitor_id"`
	EvaluationID string    `json:"evaluation_id,omitempty"`
	ChannelID    string    `json:"channel_id"`
	ChannelName  string    `json:"channel_name"`
	ChannelType  string    `json:"channel_type"`
	EventType    string    `json:"event_type"`
	Status       string    `json:"status"`
	Attempts     int       `json:"attempts"`
	HTTPStatus   int       `json:"http_status,omitempty"`
	Error        string    `json:"error,omitempty"`
	DeliveredAt  time.Time `json:"delivered_at"`
}

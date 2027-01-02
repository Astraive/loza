package models

import (
	"encoding/json"
	"testing"
)

func TestNotificationChannel_HasMaskedSecretPlaceholder(t *testing.T) {
	tests := []struct {
		name string
		ch   *NotificationChannel
		want bool
	}{
		{
			name: "nil channel",
			ch:   nil,
			want: false,
		},
		{
			name: "no secrets",
			ch: &NotificationChannel{
				Type:   "webhook",
				Config: map[string]any{"url": "https://example.com/hook"},
			},
			want: false,
		},
		{
			name: "masked placeholder in config secret key",
			ch: &NotificationChannel{
				Type: "webhook",
				Config: map[string]any{
					"url":   "https://example.com/hook",
					"token": MaskedSecretPlaceholder,
				},
			},
			want: true,
		},
		{
			name: "masked placeholder in secrets map",
			ch: &NotificationChannel{
				Type:    "webhook",
				Config:  map[string]any{"url": "https://example.com/hook"},
				Secrets: map[string]string{"token": " " + MaskedSecretPlaceholder + " "},
			},
			want: true,
		},
		{
			name: "masked placeholder in non-secret config key ignored",
			ch: &NotificationChannel{
				Type: "webhook",
				Config: map[string]any{
					"url":   "https://example.com/hook",
					"label": MaskedSecretPlaceholder,
				},
			},
			want: false,
		},
		{
			name: "real secret provided",
			ch: &NotificationChannel{
				Type:    "webhook",
				Config:  map[string]any{"url": "https://example.com/hook"},
				Secrets: map[string]string{"token": "fresh-token-123"},
			},
			want: false,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if got := tc.ch.HasMaskedSecretPlaceholder(); got != tc.want {
				t.Fatalf("HasMaskedSecretPlaceholder() = %v, want %v", got, tc.want)
			}
		})
	}
}

func TestNotificationChannel_DestinationChanged(t *testing.T) {
	tests := []struct {
		name     string
		existing *NotificationChannel
		updated  *NotificationChannel
		want     bool
	}{
		{
			name:     "nil existing",
			existing: nil,
			updated:  &NotificationChannel{Type: "webhook", Config: map[string]any{"url": "https://a.example/hook"}},
			want:     false,
		},
		{
			name: "webhook unchanged url with whitespace and default port normalization",
			existing: &NotificationChannel{
				Type:   "webhook",
				Config: map[string]any{"url": "https://hooks.example.com/alert"},
			},
			updated: &NotificationChannel{
				Name:   "Renamed",
				Type:   "webhook",
				Config: map[string]any{"url": "  HTTPS://Hooks.Example.COM:443/alert  "},
			},
			want: false,
		},
		{
			name: "webhook url host changed",
			existing: &NotificationChannel{
				Type:   "webhook",
				Config: map[string]any{"url": "https://hooks.example.com/alert"},
			},
			updated: &NotificationChannel{
				Type:   "webhook",
				Config: map[string]any{"url": "https://attacker.example.com/alert"},
			},
			want: true,
		},
		{
			name: "webhook url port changed",
			existing: &NotificationChannel{
				Type:   "webhook",
				Config: map[string]any{"url": "http://127.0.0.1:9001/orig"},
			},
			updated: &NotificationChannel{
				Type:   "webhook",
				Config: map[string]any{"url": "http://127.0.0.1:9002/orig"},
			},
			want: true,
		},
		{
			name: "webhook url path changed",
			existing: &NotificationChannel{
				Type:   "webhook",
				Config: map[string]any{"url": "https://hooks.example.com/v1/alert"},
			},
			updated: &NotificationChannel{
				Type:   "webhook",
				Config: map[string]any{"url": "https://hooks.example.com/v2/alert"},
			},
			want: true,
		},
		{
			name: "webhook url scheme changed",
			existing: &NotificationChannel{
				Type:   "webhook",
				Config: map[string]any{"url": "https://hooks.example.com/alert"},
			},
			updated: &NotificationChannel{
				Type:   "webhook",
				Config: map[string]any{"url": "http://hooks.example.com/alert"},
			},
			want: true,
		},
		{
			name: "webhook switch from config.url to secrets.webhook_url",
			existing: &NotificationChannel{
				Type:   "webhook",
				Config: map[string]any{"url": "https://hooks.example.com/alert"},
			},
			updated: &NotificationChannel{
				Type:    "webhook",
				Config:  map[string]any{},
				Secrets: map[string]string{"webhook_url": "https://hooks.example.com/alert"},
			},
			want: true,
		},
		{
			name: "webhook switch from secrets.webhook_url to config.url",
			existing: &NotificationChannel{
				Type:    "webhook",
				Config:  map[string]any{},
				Secrets: map[string]string{"webhook_url": "https://hooks.example.com/alert"},
			},
			updated: &NotificationChannel{
				Type:   "webhook",
				Config: map[string]any{"url": "https://hooks.example.com/alert"},
			},
			want: true,
		},
		{
			name: "slack non-destination channel edit with omitted webhook_url",
			existing: &NotificationChannel{
				Type:    "slack",
				Config:  map[string]any{"channel": "#ops"},
				Secrets: map[string]string{"webhook_url": "https://hooks.slack.com/services/T/B/X"},
			},
			updated: &NotificationChannel{
				Type:   "slack",
				Config: map[string]any{"channel": "#alerts"},
			},
			want: false,
		},
		{
			name: "slack non-destination edit with masked webhook_url",
			existing: &NotificationChannel{
				Type:    "slack",
				Config:  map[string]any{"channel": "#ops"},
				Secrets: map[string]string{"webhook_url": "https://hooks.slack.com/services/T/B/X"},
			},
			updated: &NotificationChannel{
				Type:    "slack",
				Config:  map[string]any{"channel": "#alerts"},
				Secrets: map[string]string{"webhook_url": MaskedSecretPlaceholder},
			},
			want: false,
		},
		{
			name: "slack webhook_url changed",
			existing: &NotificationChannel{
				Type:    "slack",
				Config:  map[string]any{"channel": "#ops"},
				Secrets: map[string]string{"webhook_url": "https://hooks.slack.com/services/T/B/OLD"},
			},
			updated: &NotificationChannel{
				Type:    "slack",
				Config:  map[string]any{"channel": "#ops"},
				Secrets: map[string]string{"webhook_url": "https://hooks.slack.com/services/T/B/NEW"},
			},
			want: true,
		},
		{
			name: "pagerduty default events_url equivalent to explicit default",
			existing: &NotificationChannel{
				Type:   "pagerduty",
				Config: map[string]any{"urgency": "high"},
			},
			updated: &NotificationChannel{
				Type:   "pagerduty",
				Config: map[string]any{"urgency": "low", "events_url": "  https://events.pagerduty.com:443/v2/enqueue "},
			},
			want: false,
		},
		{
			name: "pagerduty events_url changed",
			existing: &NotificationChannel{
				Type:   "pagerduty",
				Config: map[string]any{},
			},
			updated: &NotificationChannel{
				Type:   "pagerduty",
				Config: map[string]any{"events_url": "https://attacker.example/v2/enqueue"},
			},
			want: true,
		},
		{
			name: "email default smtp_port equivalent to explicit 587 and recipients edit",
			existing: &NotificationChannel{
				Type: "email",
				Config: map[string]any{
					"smtp_host":  "smtp.example.com",
					"smtp_user":  "alerts@example.com",
					"recipients": []string{"a@example.com"},
				},
			},
			updated: &NotificationChannel{
				Type: "email",
				Config: map[string]any{
					"smtp_host":  "  SMTP.Example.COM ",
					"smtp_port":  "587",
					"smtp_user":  "alerts@example.com",
					"recipients": []string{"b@example.com"},
				},
			},
			want: false,
		},
		{
			name: "email numeric smtp_port equivalent to default 587",
			existing: &NotificationChannel{
				Type: "email",
				Config: map[string]any{
					"smtp_host": "smtp.example.com",
					"smtp_port": float64(587),
				},
			},
			updated: &NotificationChannel{
				Type: "email",
				Config: map[string]any{
					"smtp_host": "smtp.example.com",
					"smtp_port": json.Number("587"),
				},
			},
			want: false,
		},
		{
			name: "email smtp_host changed",
			existing: &NotificationChannel{
				Type: "email",
				Config: map[string]any{
					"smtp_host": "smtp.example.com",
					"smtp_port": "587",
					"smtp_user": "alerts@example.com",
				},
			},
			updated: &NotificationChannel{
				Type: "email",
				Config: map[string]any{
					"smtp_host": "smtp.attacker.example",
					"smtp_port": "587",
					"smtp_user": "alerts@example.com",
				},
			},
			want: true,
		},
		{
			name: "email smtp_port changed",
			existing: &NotificationChannel{
				Type: "email",
				Config: map[string]any{
					"smtp_host": "smtp.example.com",
					"smtp_port": "587",
				},
			},
			updated: &NotificationChannel{
				Type: "email",
				Config: map[string]any{
					"smtp_host": "smtp.example.com",
					"smtp_port": "2525",
				},
			},
			want: true,
		},
		{
			name: "email smtp_user changed",
			existing: &NotificationChannel{
				Type: "email",
				Config: map[string]any{
					"smtp_host": "smtp.example.com",
					"smtp_user": "alerts@example.com",
				},
			},
			updated: &NotificationChannel{
				Type: "email",
				Config: map[string]any{
					"smtp_host": "smtp.example.com",
					"smtp_user": "other@example.com",
				},
			},
			want: true,
		},
		{
			name: "cross-type update",
			existing: &NotificationChannel{
				Type:   "pagerduty",
				Config: map[string]any{},
			},
			updated: &NotificationChannel{
				Type:   "webhook",
				Config: map[string]any{"url": "https://hooks.example.com/alert"},
			},
			want: true,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if got := tc.updated.DestinationChanged(tc.existing); got != tc.want {
				t.Fatalf("DestinationChanged() = %v, want %v", got, tc.want)
			}
		})
	}
}

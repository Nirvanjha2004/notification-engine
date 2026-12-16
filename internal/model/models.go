package model

import (
	"encoding/json"
	"time"
)

// Channel represents a supported notification delivery channel.
type Channel string

const (
	ChannelEmail   Channel = "email"
	ChannelSMS     Channel = "sms"
	ChannelWebhook Channel = "webhook"
)

// IsValid reports whether the channel is supported.
func (c Channel) IsValid() bool {
	switch c {
	case ChannelEmail, ChannelSMS, ChannelWebhook:
		return true
	default:
		return false
	}
}

// NotificationStatus represents the lifecycle state of a notification.
type NotificationStatus string

const (
	StatusQueued     NotificationStatus = "QUEUED"
	StatusProcessing NotificationStatus = "PROCESSING"
	StatusDelivered  NotificationStatus = "DELIVERED"
	StatusFailedDLQ  NotificationStatus = "FAILED_DLQ"
)

// Template represents a reusable notification template stored in PostgreSQL.
type Template struct {
	ID              string    `json:"id"`
	Name            string    `json:"name"`
	Channel         Channel   `json:"channel"`
	SubjectTemplate string    `json:"subject_template"`
	BodyTemplate    string    `json:"body_template"`
	CreatedAt       time.Time `json:"created_at"`
	UpdatedAt       time.Time `json:"updated_at"`
}

// RenderedPayload holds the rendered content saved alongside a notification.
type RenderedPayload struct {
	TemplateID string            `json:"template_id,omitempty"`
	Subject    string            `json:"subject,omitempty"`
	Body       string            `json:"body"`
	Variables  map[string]string `json:"variables,omitempty"`
}

// Notification represents a queued or delivered notification record.
type Notification struct {
	ID              string             `json:"notification_id"`
	IdempotencyKey  *string            `json:"idempotency_key,omitempty"`
	Channel         Channel            `json:"channel"`
	Recipient       string             `json:"recipient"`
	TemplateID      *string            `json:"template_id,omitempty"`
	RenderedPayload json.RawMessage    `json:"rendered_payload"`
	Status          NotificationStatus `json:"status"`
	RetryCount      int                `json:"retry_count"`
	CreatedAt       time.Time          `json:"created_at"`
	UpdatedAt       time.Time          `json:"updated_at"`
	Attempts        []DeliveryAttempt  `json:"delivery_attempts"`
}

// DeliveryAttempt logs a single delivery attempt by a worker.
type DeliveryAttempt struct {
	ID                 int64     `json:"id"`
	NotificationID     string    `json:"notification_id"`
	AttemptNumber      int       `json:"attempt_number"`
	ProviderStatusCode *int      `json:"provider_status_code,omitempty"`
	ErrorMessage       string    `json:"error_message,omitempty"`
	LatencyMs          int       `json:"latency_ms"`
	AttemptedAt        time.Time `json:"attempted_at"`
}

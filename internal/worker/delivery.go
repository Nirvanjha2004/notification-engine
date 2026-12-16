package worker

import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/smtp"
	"time"

	"github.com/Nirvanjha2004/notification-engine/internal/queue"
)

// Sender delivers a notification job for a specific channel.
type Sender interface {
	Send(ctx context.Context, job queue.Job) (statusCode int, err error)
}

// ComputeSignature generates the HMAC-SHA256 webhook signature header value.
func ComputeSignature(secret string, payload []byte) string {
	mac := hmac.New(sha256.New, []byte(secret))
	mac.Write(payload)
	return "sha256=" + hex.EncodeToString(mac.Sum(nil))
}

// WebhookSender POSTs JSON payloads signed with HMAC-SHA256.
type WebhookSender struct {
	secret string
	client *http.Client
}

// NewWebhookSender creates a WebhookSender with timeout and HMAC signing secret.
func NewWebhookSender(secret string, timeout time.Duration) *WebhookSender {
	if timeout <= 0 {
		timeout = 3 * time.Second
	}
	return &WebhookSender{
		secret: secret,
		client: &http.Client{Timeout: timeout},
	}
}

func (s *WebhookSender) Send(ctx context.Context, job queue.Job) (int, error) {
	payload, err := json.Marshal(map[string]any{
		"notification_id": job.NotificationID,
		"channel":         job.Channel,
		"subject":         job.Subject,
		"body":            job.Body,
	})
	if err != nil {
		return 0, fmt.Errorf("marshal webhook payload: %w", err)
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, job.Recipient, bytes.NewReader(payload))
	if err != nil {
		return 0, fmt.Errorf("build webhook request: %w", err)
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("X-Notification-ID", job.NotificationID)
	if s.secret != "" {
		req.Header.Set("X-Webhook-Signature", ComputeSignature(s.secret, payload))
	}

	resp, err := s.client.Do(req)
	if err != nil {
		return 0, fmt.Errorf("webhook request failed: %w", err)
	}
	defer func() {
		_, _ = io.Copy(io.Discard, resp.Body)
		_ = resp.Body.Close()
	}()

	if resp.StatusCode >= 400 {
		return resp.StatusCode, fmt.Errorf("webhook returned status %d", resp.StatusCode)
	}
	return resp.StatusCode, nil
}

// SMSSender delivers SMS notifications via an HTTP gateway (e.g., mock Twilio server).
type SMSSender struct {
	gatewayURL string
	client     *http.Client
}

// NewSMSSender creates an SMSSender targeting gatewayURL.
func NewSMSSender(gatewayURL string, timeout time.Duration) *SMSSender {
	if timeout <= 0 {
		timeout = 3 * time.Second
	}
	return &SMSSender{
		gatewayURL: gatewayURL,
		client:     &http.Client{Timeout: timeout},
	}
}

func (s *SMSSender) Send(ctx context.Context, job queue.Job) (int, error) {
	payload, err := json.Marshal(map[string]string{
		"notification_id": job.NotificationID,
		"to":              job.Recipient,
		"message":         job.Body,
	})
	if err != nil {
		return 0, fmt.Errorf("marshal sms payload: %w", err)
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, s.gatewayURL, bytes.NewReader(payload))
	if err != nil {
		return 0, fmt.Errorf("build sms request: %w", err)
	}
	req.Header.Set("Content-Type", "application/json")

	resp, err := s.client.Do(req)
	if err != nil {
		return 0, fmt.Errorf("sms gateway request failed: %w", err)
	}
	defer func() {
		_, _ = io.Copy(io.Discard, resp.Body)
		_ = resp.Body.Close()
	}()

	if resp.StatusCode >= 400 {
		return resp.StatusCode, fmt.Errorf("sms gateway returned status %d", resp.StatusCode)
	}
	return resp.StatusCode, nil
}

// SMTPSender sends emails over SMTP (compatible with local MailHog).
type SMTPSender struct {
	addr     string
	from     string
	sendMail func(addr string, a smtp.Auth, from string, to []string, msg []byte) error
}

// NewSMTPSender creates an SMTPSender targeting addr (e.g., "localhost:1025").
func NewSMTPSender(addr, from string) *SMTPSender {
	if from == "" {
		from = "noreply@notification-engine.local"
	}
	return &SMTPSender{
		addr:     addr,
		from:     from,
		sendMail: smtp.SendMail,
	}
}

func (s *SMTPSender) Send(_ context.Context, job queue.Job) (int, error) {
	subject := job.Subject
	if subject == "" {
		subject = "Notification"
	}
	msg := fmt.Sprintf("From: %s\r\nTo: %s\r\nSubject: %s\r\nMIME-Version: 1.0\r\nContent-Type: text/plain; charset=UTF-8\r\n\r\n%s\r\n",
		s.from, job.Recipient, subject, job.Body)

	if err := s.sendMail(s.addr, nil, s.from, []string{job.Recipient}, []byte(msg)); err != nil {
		return 500, fmt.Errorf("smtp send failed: %w", err)
	}
	return 250, nil
}

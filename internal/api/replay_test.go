package api

import (
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"

	"github.com/Nirvanjha2004/notification-engine/internal/model"
	"github.com/Nirvanjha2004/notification-engine/internal/queue"
	"github.com/Nirvanjha2004/notification-engine/internal/template"
)

type recordingPublisher struct {
	mu   sync.Mutex
	jobs []queue.Job
}

func (p *recordingPublisher) Publish(_ context.Context, job queue.Job) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.jobs = append(p.jobs, job)
	return nil
}

func (p *recordingPublisher) PublishDLQ(_ context.Context, _ queue.Job) error { return nil }

func TestReplayNotification(t *testing.T) {
	store := newMemoryStore()
	pub := &recordingPublisher{}
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	h := NewHandler(store, template.NewLocalRenderer(), logger, WithPublisher(pub))
	router := NewRouter(h, logger)

	// Seed a DELIVERED notification and a FAILED_DLQ notification.
	payloadBytes, _ := json.Marshal(model.RenderedPayload{
		Subject: "Alert",
		Body:    "Payment failed",
	})
	_, _ = store.CreateNotification(context.Background(), &model.Notification{
		ID:              "ntf_delivered_1",
		Channel:         model.ChannelWebhook,
		Recipient:       "https://partner.example/hook",
		RenderedPayload: payloadBytes,
		Status:          model.StatusDelivered,
	})
	_, _ = store.CreateNotification(context.Background(), &model.Notification{
		ID:              "ntf_dlq_1",
		Channel:         model.ChannelWebhook,
		Recipient:       "https://partner.example/hook",
		RenderedPayload: payloadBytes,
		Status:          model.StatusFailedDLQ,
		RetryCount:      5,
	})

	t.Run("returns 404 for unknown notification", func(t *testing.T) {
		req := httptest.NewRequest(http.MethodPost, "/api/v1/notifications/ntf_missing/replay", nil)
		rec := httptest.NewRecorder()
		router.ServeHTTP(rec, req)
		if rec.Code != http.StatusNotFound {
			t.Fatalf("status = %d, want 404", rec.Code)
		}
	})

	t.Run("returns 409 Conflict if notification is not in FAILED_DLQ", func(t *testing.T) {
		req := httptest.NewRequest(http.MethodPost, "/api/v1/notifications/ntf_delivered_1/replay", nil)
		rec := httptest.NewRecorder()
		router.ServeHTTP(rec, req)
		if rec.Code != http.StatusConflict {
			t.Fatalf("status = %d, want 409; body=%s", rec.Code, rec.Body.String())
		}
	})

	t.Run("requeues FAILED_DLQ notification and publishes to RabbitMQ", func(t *testing.T) {
		req := httptest.NewRequest(http.MethodPost, "/api/v1/notifications/ntf_dlq_1/replay", nil)
		rec := httptest.NewRecorder()
		router.ServeHTTP(rec, req)
		if rec.Code != http.StatusAccepted {
			t.Fatalf("status = %d, want 202; body=%s", rec.Code, rec.Body.String())
		}

		updated, err := store.GetNotificationByID(context.Background(), "ntf_dlq_1")
		if err != nil {
			t.Fatalf("get updated: %v", err)
		}
		if updated.Status != model.StatusQueued || updated.RetryCount != 0 {
			t.Fatalf("updated status=%s retry_count=%d, want QUEUED and 0", updated.Status, updated.RetryCount)
		}

		pub.mu.Lock()
		defer pub.mu.Unlock()
		if len(pub.jobs) != 1 || pub.jobs[0].NotificationID != "ntf_dlq_1" || pub.jobs[0].Attempt != 1 {
			t.Fatalf("expected 1 republished job with attempt=1, got %+v", pub.jobs)
		}
	})
}

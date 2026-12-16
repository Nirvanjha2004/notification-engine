package worker

import (
	"context"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Nirvanjha2004/notification-engine/internal/model"
	"github.com/Nirvanjha2004/notification-engine/internal/queue"
)

type stubPublisher struct {
	mu        sync.Mutex
	published []queue.Job
	dlq       []queue.Job
}

func (p *stubPublisher) Publish(_ context.Context, job queue.Job) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.published = append(p.published, job)
	return nil
}

func (p *stubPublisher) PublishDLQ(_ context.Context, job queue.Job) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.dlq = append(p.dlq, job)
	return nil
}

func TestBackoffDelay_ExponentialWithJitter(t *testing.T) {
	base := 2 * time.Second
	expectedMin := []time.Duration{
		2 * time.Second,
		4 * time.Second,
		8 * time.Second,
		16 * time.Second,
		32 * time.Second,
	}

	for attempt := 1; attempt <= 5; attempt++ {
		d := BackoffDelay(base, attempt, 0.2)
		minD := expectedMin[attempt-1]
		maxD := time.Duration(float64(minD) * 1.2)
		if d < minD || d > maxD {
			t.Fatalf("attempt %d: delay %v out of bounds [%v, %v]", attempt, d, minD, maxD)
		}
	}
}

func TestWorkerPool_RetriesThenDelivers(t *testing.T) {
	var calls atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		n := calls.Add(1)
		if n <= 2 {
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		w.WriteHeader(http.StatusOK)
	}))
	t.Cleanup(srv.Close)

	store := newStubWorkerStore()
	pub := &stubPublisher{}
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))

	pool := NewPool(PoolConfig{
		Concurrency:  2,
		Store:        store,
		Publisher:    pub,
		MaxRetries:   5,
		BaseBackoff:  5 * time.Millisecond,
		JitterFactor: 0.1,
		Senders: map[model.Channel]Sender{
			model.ChannelWebhook: NewWebhookSender("secret", 2*time.Second),
		},
		Logger: logger,
	})

	err := pool.ProcessJob(context.Background(), queue.Job{
		NotificationID: "ntf_retry_recover",
		Channel:        model.ChannelWebhook,
		Recipient:      srv.URL,
		Body:           "hello",
		Attempt:        1,
		MaxRetries:     5,
	})
	if err != nil {
		t.Fatalf("expected eventual success, got err: %v", err)
	}

	store.mu.Lock()
	defer store.mu.Unlock()
	if store.statuses["ntf_retry_recover"] != model.StatusDelivered {
		t.Fatalf("status = %s, want DELIVERED", store.statuses["ntf_retry_recover"])
	}
	if store.retries["ntf_retry_recover"] != 2 {
		t.Fatalf("retry_count = %d, want 2", store.retries["ntf_retry_recover"])
	}
	if len(store.attempts["ntf_retry_recover"]) != 3 {
		t.Fatalf("attempts = %d, want 3", len(store.attempts["ntf_retry_recover"]))
	}
	if len(pub.dlq) != 0 {
		t.Fatalf("dlq count = %d, want 0", len(pub.dlq))
	}
}

func TestWorkerPool_ExhaustsRetriesAndMovesToDLQ(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusInternalServerError)
	}))
	t.Cleanup(srv.Close)

	store := newStubWorkerStore()
	pub := &stubPublisher{}
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))

	pool := NewPool(PoolConfig{
		Concurrency:  2,
		Store:        store,
		Publisher:    pub,
		MaxRetries:   5,
		BaseBackoff:  2 * time.Millisecond,
		JitterFactor: 0.1,
		Senders: map[model.Channel]Sender{
			model.ChannelWebhook: NewWebhookSender("secret", 2*time.Second),
		},
		Logger: logger,
	})

	err := pool.ProcessJob(context.Background(), queue.Job{
		NotificationID: "ntf_dlq_case",
		Channel:        model.ChannelWebhook,
		Recipient:      srv.URL,
		Body:           "hello",
		Attempt:        1,
		MaxRetries:     5,
	})
	if err == nil {
		t.Fatal("expected error after exhausting retries, got nil")
	}

	store.mu.Lock()
	defer store.mu.Unlock()
	if store.statuses["ntf_dlq_case"] != model.StatusFailedDLQ {
		t.Fatalf("status = %s, want FAILED_DLQ", store.statuses["ntf_dlq_case"])
	}
	if len(store.attempts["ntf_dlq_case"]) != 5 {
		t.Fatalf("attempts = %d, want 5", len(store.attempts["ntf_dlq_case"]))
	}
	if len(pub.dlq) != 1 || pub.dlq[0].NotificationID != "ntf_dlq_case" {
		t.Fatalf("expected 1 DLQ job for ntf_dlq_case, got %+v", pub.dlq)
	}
}

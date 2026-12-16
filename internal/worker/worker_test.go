package worker

import (
	"context"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"net/smtp"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Nirvanjha2004/notification-engine/internal/model"
	"github.com/Nirvanjha2004/notification-engine/internal/queue"
)

type stubWorkerStore struct {
	mu       sync.Mutex
	statuses map[string]model.NotificationStatus
	retries  map[string]int
	attempts map[string][]model.DeliveryAttempt
}

func newStubWorkerStore() *stubWorkerStore {
	return &stubWorkerStore{
		statuses: make(map[string]model.NotificationStatus),
		retries:  make(map[string]int),
		attempts: make(map[string][]model.DeliveryAttempt),
	}
}

func (s *stubWorkerStore) UpdateNotificationStatus(_ context.Context, id string, status model.NotificationStatus, retryCount int) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.statuses[id] = status
	s.retries[id] = retryCount
	return nil
}

func (s *stubWorkerStore) RecordDeliveryAttempt(_ context.Context, attempt *model.DeliveryAttempt) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.attempts[attempt.NotificationID] = append(s.attempts[attempt.NotificationID], *attempt)
	return nil
}

func TestWebhookSender_SignsHMACSHA256(t *testing.T) {
	const secret = "whsec_test_secret_123"
	var gotSig string
	var gotBody []byte

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotSig = r.Header.Get("X-Webhook-Signature")
		gotBody, _ = io.ReadAll(r.Body)
		w.WriteHeader(http.StatusOK)
	}))
	t.Cleanup(srv.Close)

	sender := NewWebhookSender(secret, 3*time.Second)
	code, err := sender.Send(context.Background(), queue.Job{
		NotificationID: "ntf_01WEBHOOK",
		Channel:        model.ChannelWebhook,
		Recipient:      srv.URL,
		Subject:        "Payment",
		Body:           "Hello Rahul",
	})
	if err != nil {
		t.Fatalf("Send failed: %v", err)
	}
	if code != http.StatusOK {
		t.Fatalf("status code = %d, want 200", code)
	}

	wantSig := ComputeSignature(secret, gotBody)
	if gotSig != wantSig {
		t.Fatalf("X-Webhook-Signature = %q, want %q", gotSig, wantSig)
	}
}

func TestSMSSender_PostsToGateway(t *testing.T) {
	var received atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		received.Add(1)
		w.WriteHeader(http.StatusAccepted)
	}))
	t.Cleanup(srv.Close)

	sender := NewSMSSender(srv.URL, 3*time.Second)
	code, err := sender.Send(context.Background(), queue.Job{
		NotificationID: "ntf_01SMS",
		Channel:        model.ChannelSMS,
		Recipient:      "+919876543210",
		Body:           "Your OTP is 482910",
	})
	if err != nil {
		t.Fatalf("Send failed: %v", err)
	}
	if code != http.StatusAccepted {
		t.Fatalf("status = %d, want 202", code)
	}
	if received.Load() != 1 {
		t.Fatalf("gateway received %d requests, want 1", received.Load())
	}
}

func TestSMTPSender_FormatsAndSendsEmail(t *testing.T) {
	var sentAddr, sentFrom string
	var sentTo []string
	var sentMsg string

	sender := NewSMTPSender("localhost:1025", "noreply@notify.local")
	sender.sendMail = func(addr string, _ smtp.Auth, from string, to []string, msg []byte) error {
		sentAddr = addr
		sentFrom = from
		sentTo = to
		sentMsg = string(msg)
		return nil
	}

	code, err := sender.Send(context.Background(), queue.Job{
		NotificationID: "ntf_01EMAIL",
		Channel:        model.ChannelEmail,
		Recipient:      "user@example.com",
		Subject:        "Welcome!",
		Body:           "Hello Nirva",
	})
	if err != nil {
		t.Fatalf("Send failed: %v", err)
	}
	if code != 250 {
		t.Fatalf("code = %d, want 250", code)
	}
	if sentAddr != "localhost:1025" || sentFrom != "noreply@notify.local" || len(sentTo) != 1 || sentTo[0] != "user@example.com" {
		t.Fatalf("unexpected smtp params: addr=%s from=%s to=%v", sentAddr, sentFrom, sentTo)
	}
	if !strings.Contains(sentMsg, "Subject: Welcome!") || !strings.Contains(sentMsg, "Hello Nirva") {
		t.Fatalf("unexpected email body: %q", sentMsg)
	}
}

func TestWorkerPool_ProcessesConcurrentJobs(t *testing.T) {
	var delivered atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		delivered.Add(1)
		w.WriteHeader(http.StatusOK)
	}))
	t.Cleanup(srv.Close)

	store := newStubWorkerStore()
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	pool := NewPool(PoolConfig{
		Concurrency: 10,
		Store:       store,
		Senders: map[model.Channel]Sender{
			model.ChannelWebhook: NewWebhookSender("secret", 3*time.Second),
		},
		Logger: logger,
	})

	ctx, cancel := context.WithCancel(context.Background())
	jobs := make(chan queue.Job, 20)
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		pool.Run(ctx, jobs)
	}()

	const total = 20
	for i := 0; i < total; i++ {
		jobs <- queue.Job{
			NotificationID: "ntf_batch_" + string(rune('A'+i)),
			Channel:        model.ChannelWebhook,
			Recipient:      srv.URL,
			Body:           "payload",
		}
	}
	close(jobs)
	wg.Wait()
	cancel()

	if delivered.Load() != total {
		t.Fatalf("delivered = %d, want %d", delivered.Load(), total)
	}
	store.mu.Lock()
	defer store.mu.Unlock()
	if len(store.statuses) != total {
		t.Fatalf("recorded statuses = %d, want %d", len(store.statuses), total)
	}
	for id, st := range store.statuses {
		if st != model.StatusDelivered {
			t.Fatalf("notification %s status = %s, want DELIVERED", id, st)
		}
		if len(store.attempts[id]) != 1 {
			t.Fatalf("notification %s attempts = %d, want 1", id, len(store.attempts[id]))
		}
	}
}

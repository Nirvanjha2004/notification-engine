package api

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	appmw "github.com/Nirvanjha2004/notification-engine/internal/middleware"
	"github.com/Nirvanjha2004/notification-engine/internal/model"
	"github.com/Nirvanjha2004/notification-engine/internal/repository"
	"github.com/Nirvanjha2004/notification-engine/internal/template"
	"github.com/alicebob/miniredis/v2"
	"github.com/redis/go-redis/v9"
)

type memoryStore struct {
	mu            sync.RWMutex
	templates     map[string]*model.Template
	notifications map[string]*model.Notification
	byIdempKey    map[string]string
}

func newMemoryStore() *memoryStore {
	return &memoryStore{
		templates:     make(map[string]*model.Template),
		notifications: make(map[string]*model.Notification),
		byIdempKey:    make(map[string]string),
	}
}

func (m *memoryStore) Ping(_ context.Context) error { return nil }

func (m *memoryStore) UpsertTemplate(_ context.Context, tpl *model.Template) (*model.Template, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	now := time.Now().UTC()
	cp := *tpl
	if existing, ok := m.templates[tpl.ID]; ok {
		cp.CreatedAt = existing.CreatedAt
	} else {
		cp.CreatedAt = now
	}
	cp.UpdatedAt = now
	m.templates[tpl.ID] = &cp
	return &cp, nil
}

func (m *memoryStore) GetTemplateByID(_ context.Context, id string) (*model.Template, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	tpl, ok := m.templates[id]
	if !ok {
		return nil, repository.ErrNotFound
	}
	cp := *tpl
	return &cp, nil
}

func (m *memoryStore) ListTemplates(_ context.Context) ([]model.Template, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	out := make([]model.Template, 0, len(m.templates))
	for _, t := range m.templates {
		out = append(out, *t)
	}
	return out, nil
}

func (m *memoryStore) CreateNotification(_ context.Context, n *model.Notification) (*model.Notification, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if n.IdempotencyKey != nil {
		if _, exists := m.byIdempKey[*n.IdempotencyKey]; exists {
			return nil, repository.ErrDuplicateIdempotencyKey
		}
	}
	now := time.Now().UTC()
	cp := *n
	cp.CreatedAt = now
	cp.UpdatedAt = now
	cp.Attempts = make([]model.DeliveryAttempt, 0)
	m.notifications[cp.ID] = &cp
	if cp.IdempotencyKey != nil {
		m.byIdempKey[*cp.IdempotencyKey] = cp.ID
	}
	return &cp, nil
}

func (m *memoryStore) GetNotificationByID(_ context.Context, id string) (*model.Notification, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	n, ok := m.notifications[id]
	if !ok {
		return nil, repository.ErrNotFound
	}
	cp := *n
	return &cp, nil
}

func (m *memoryStore) GetNotificationByIdempotencyKey(_ context.Context, key string) (*model.Notification, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	id, ok := m.byIdempKey[key]
	if !ok {
		return nil, repository.ErrNotFound
	}
	cp := *m.notifications[id]
	return &cp, nil
}

func (m *memoryStore) UpdateNotificationStatus(_ context.Context, id string, status model.NotificationStatus, retryCount int) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	n, ok := m.notifications[id]
	if !ok {
		return repository.ErrNotFound
	}
	n.Status = status
	n.RetryCount = retryCount
	n.UpdatedAt = time.Now().UTC()
	return nil
}

func (m *memoryStore) RecordDeliveryAttempt(_ context.Context, attempt *model.DeliveryAttempt) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	n, ok := m.notifications[attempt.NotificationID]
	if !ok {
		return repository.ErrNotFound
	}
	n.Attempts = append(n.Attempts, *attempt)
	return nil
}

func newTestRouter() http.Handler {
	store := newMemoryStore()
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	h := NewHandler(store, template.NewLocalRenderer(), logger)
	return NewRouter(h, logger)
}

func TestTemplateAndNotificationFlow(t *testing.T) {
	router := newTestRouter()

	// 1. Create a reusable template
	tplPayload := `{
		"id": "payment_success_v1",
		"name": "Payment Success Webhook",
		"channel": "webhook",
		"subject_template": "Payment {{txn_id}}",
		"body_template": "Hello {{user_name}}, paid {{amount}} ({{txn_id}})"
	}`
	req := httptest.NewRequest(http.MethodPost, "/api/v1/templates", bytes.NewBufferString(tplPayload))
	req.Header.Set("Content-Type", "application/json")
	rec := httptest.NewRecorder()
	router.ServeHTTP(rec, req)

	if rec.Code != http.StatusCreated {
		t.Fatalf("POST /api/v1/templates status = %d, want 201; body=%s", rec.Code, rec.Body.String())
	}

	// 2. Enqueue a notification using that template
	notifPayload := `{
		"channel": "webhook",
		"recipient": "https://partner-app.com/webhooks/payment",
		"template_id": "payment_success_v1",
		"variables": {
			"user_name": "Rahul",
			"amount": "INR 2,500",
			"txn_id": "TXN_99812"
		}
	}`
	req = httptest.NewRequest(http.MethodPost, "/api/v1/notifications", bytes.NewBufferString(notifPayload))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("X-API-Key", "client_live_key_123")
	req.Header.Set("Idempotency-Key", "order_9821_payment_alert")
	rec = httptest.NewRecorder()
	router.ServeHTTP(rec, req)

	if rec.Code != http.StatusAccepted {
		t.Fatalf("POST /api/v1/notifications status = %d, want 202; body=%s", rec.Code, rec.Body.String())
	}

	var createResp createNotificationResponse
	if err := json.Unmarshal(rec.Body.Bytes(), &createResp); err != nil {
		t.Fatalf("unmarshal create response: %v", err)
	}
	if createResp.NotificationID == "" {
		t.Fatal("expected non-empty notification_id")
	}
	if createResp.Status != model.StatusQueued {
		t.Fatalf("status = %q, want QUEUED", createResp.Status)
	}
	if createResp.Deduplicated {
		t.Fatal("expected deduplicated = false on first request")
	}

	// 3. Re-sending with same Idempotency-Key returns deduplicated=true and same ID
	req = httptest.NewRequest(http.MethodPost, "/api/v1/notifications", bytes.NewBufferString(notifPayload))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Idempotency-Key", "order_9821_payment_alert")
	rec = httptest.NewRecorder()
	router.ServeHTTP(rec, req)

	if rec.Code != http.StatusAccepted {
		t.Fatalf("duplicate POST status = %d, want 202", rec.Code)
	}
	var dupResp createNotificationResponse
	if err := json.Unmarshal(rec.Body.Bytes(), &dupResp); err != nil {
		t.Fatalf("unmarshal duplicate response: %v", err)
	}
	if !dupResp.Deduplicated || dupResp.NotificationID != createResp.NotificationID {
		t.Fatalf("expected deduplicated=true with id=%s, got %+v", createResp.NotificationID, dupResp)
	}

	// 4. GET /api/v1/notifications/{id} returns rendered payload and empty attempts
	req = httptest.NewRequest(http.MethodGet, "/api/v1/notifications/"+createResp.NotificationID, nil)
	rec = httptest.NewRecorder()
	router.ServeHTTP(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("GET /api/v1/notifications/{id} status = %d, want 200; body=%s", rec.Code, rec.Body.String())
	}
	var fetched model.Notification
	if err := json.Unmarshal(rec.Body.Bytes(), &fetched); err != nil {
		t.Fatalf("unmarshal fetched notification: %v", err)
	}
	var rendered model.RenderedPayload
	if err := json.Unmarshal(fetched.RenderedPayload, &rendered); err != nil {
		t.Fatalf("unmarshal rendered_payload: %v", err)
	}
	if rendered.Body != "Hello Rahul, paid INR 2,500 (TXN_99812)" {
		t.Fatalf("unexpected rendered body: %q", rendered.Body)
	}
	if fetched.Attempts == nil || len(fetched.Attempts) != 0 {
		t.Fatalf("expected empty attempts slice, got: %#v", fetched.Attempts)
	}
}

func TestValidationErrors(t *testing.T) {
	router := newTestRouter()

	cases := []struct {
		name       string
		body       string
		wantStatus int
	}{
		{
			name:       "invalid channel",
			body:       `{"channel":"push","recipient":"user@example.com","body":"hi"}`,
			wantStatus: http.StatusBadRequest,
		},
		{
			name:       "missing recipient",
			body:       `{"channel":"email","body":"hi"}`,
			wantStatus: http.StatusBadRequest,
		},
		{
			name:       "missing template_id and body",
			body:       `{"channel":"email","recipient":"user@example.com"}`,
			wantStatus: http.StatusBadRequest,
		},
		{
			name:       "unknown template_id",
			body:       `{"channel":"email","recipient":"user@example.com","template_id":"does_not_exist"}`,
			wantStatus: http.StatusNotFound,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			req := httptest.NewRequest(http.MethodPost, "/api/v1/notifications", bytes.NewBufferString(tc.body))
			req.Header.Set("Content-Type", "application/json")
			rec := httptest.NewRecorder()
			router.ServeHTTP(rec, req)
			if rec.Code != tc.wantStatus {
				t.Fatalf("got status %d, want %d; body=%s", rec.Code, tc.wantStatus, rec.Body.String())
			}
		})
	}
}

func TestRouterWithRedisProtectionGate_50ConcurrentDuplicates(t *testing.T) {
	mr := miniredis.RunT(t)
	rdb := redis.NewClient(&redis.Options{Addr: mr.Addr()})
	t.Cleanup(func() { _ = rdb.Close() })

	store := newMemoryStore()
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	h := NewHandler(store, template.NewLocalRenderer(), logger)
	router := NewRouter(h, logger, RouterOptions{
		RateLimiter:      appmw.NewRateLimiter(rdb, 500, 500),
		IdempotencyGuard: appmw.NewIdempotencyGuard(rdb, 24*time.Hour, logger),
	})

	const concurrency = 50
	var (
		wg        sync.WaitGroup
		startGate = make(chan struct{})
		mu        sync.Mutex
		fresh     int
		dedup     int
		ids       = make(map[string]struct{})
	)

	payload := `{"channel":"sms","recipient":"+919876543210","body":"Your OTP is 482910"}`
	for i := 0; i < concurrency; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-startGate
			req := httptest.NewRequest(http.MethodPost, "/api/v1/notifications", bytes.NewBufferString(payload))
			req.Header.Set("Content-Type", "application/json")
			req.Header.Set("X-API-Key", "load_test_key")
			req.Header.Set("Idempotency-Key", "otp_storm_key_001")
			rec := httptest.NewRecorder()
			router.ServeHTTP(rec, req)

			if rec.Code != http.StatusAccepted {
				t.Errorf("status = %d, want 202; body=%s", rec.Code, rec.Body.String())
				return
			}
			var resp createNotificationResponse
			if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
				t.Errorf("unmarshal: %v", err)
				return
			}
			mu.Lock()
			ids[resp.NotificationID] = struct{}{}
			if resp.Deduplicated {
				dedup++
			} else {
				fresh++
			}
			mu.Unlock()
		}()
	}

	close(startGate)
	wg.Wait()

	if len(store.notifications) != 1 {
		t.Fatalf("expected exactly 1 persisted notification, got %d", len(store.notifications))
	}
	if len(ids) != 1 {
		t.Fatalf("expected all 50 responses to share 1 notification_id, got %d distinct IDs", len(ids))
	}
	if fresh != 1 || dedup != concurrency-1 {
		t.Fatalf("fresh=%d dedup=%d, want 1 and %d", fresh, dedup, concurrency-1)
	}
}

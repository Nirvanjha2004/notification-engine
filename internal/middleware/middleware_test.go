package middleware

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/redis/go-redis/v9"
)

func newTestRedis(t *testing.T) (*miniredis.Miniredis, *redis.Client) {
	t.Helper()
	mr := miniredis.RunT(t)
	rdb := redis.NewClient(&redis.Options{Addr: mr.Addr()})
	t.Cleanup(func() { _ = rdb.Close() })
	return mr, rdb
}

func TestRateLimiter_TokenBucket(t *testing.T) {
	_, rdb := newTestRedis(t)

	// Allow 5 requests/sec with burst of 3.
	rl := NewRateLimiter(rdb, 5, 3)

	handler := rl.Middleware()(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusAccepted)
	}))

	// First 3 requests for keyA should succeed (burst=3).
	for i := 0; i < 3; i++ {
		req := httptest.NewRequest(http.MethodPost, "/api/v1/notifications", nil)
		req.Header.Set("X-API-Key", "client_key_A")
		rec := httptest.NewRecorder()
		handler.ServeHTTP(rec, req)
		if rec.Code != http.StatusAccepted {
			t.Fatalf("request %d: got status %d, want 202", i+1, rec.Code)
		}
		if rec.Header().Get("X-RateLimit-Limit") == "" {
			t.Fatalf("expected X-RateLimit-Limit header to be set")
		}
	}

	// 4th immediate request for keyA should be rate limited (429).
	req := httptest.NewRequest(http.MethodPost, "/api/v1/notifications", nil)
	req.Header.Set("X-API-Key", "client_key_A")
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, req)
	if rec.Code != http.StatusTooManyRequests {
		t.Fatalf("4th request: got status %d, want 429", rec.Code)
	}
	if rec.Header().Get("Retry-After") == "" {
		t.Fatal("expected Retry-After header on 429 response")
	}

	// A different API key (keyB) must still be allowed.
	reqB := httptest.NewRequest(http.MethodPost, "/api/v1/notifications", nil)
	reqB.Header.Set("X-API-Key", "client_key_B")
	recB := httptest.NewRecorder()
	handler.ServeHTTP(recB, reqB)
	if recB.Code != http.StatusAccepted {
		t.Fatalf("keyB request: got status %d, want 202", recB.Code)
	}

	// After waiting 250ms (> 1/5s), keyA should have at least 1 refilled token.
	time.Sleep(250 * time.Millisecond)
	reqRetry := httptest.NewRequest(http.MethodPost, "/api/v1/notifications", nil)
	reqRetry.Header.Set("X-API-Key", "client_key_A")
	recRetry := httptest.NewRecorder()
	handler.ServeHTTP(recRetry, reqRetry)
	if recRetry.Code != http.StatusAccepted {
		t.Fatalf("after refill: got status %d, want 202", recRetry.Code)
	}
}

func TestIdempotency_50ConcurrentDuplicateRequests(t *testing.T) {
	_, rdb := newTestRedis(t)
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	guard := NewIdempotencyGuard(rdb, 24*time.Hour, logger)

	var dbInsertCount atomic.Int64

	downstream := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		// Simulate small DB latency to maximize race window.
		time.Sleep(5 * time.Millisecond)
		dbInsertCount.Add(1)
		id, ok := NotificationIDFromContext(r.Context())
		if !ok || id == "" {
			t.Errorf("expected notification ID in context")
			w.WriteHeader(http.StatusInternalServerError)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusAccepted)
		_ = json.NewEncoder(w).Encode(map[string]any{
			"notification_id": id,
			"status":          "QUEUED",
			"deduplicated":    false,
		})
	})

	handler := guard.Middleware()(downstream)

	const concurrency = 50
	type respBody struct {
		NotificationID string `json:"notification_id"`
		Status         string `json:"status"`
		Deduplicated   bool   `json:"deduplicated"`
	}

	var (
		wg          sync.WaitGroup
		startGate   = make(chan struct{})
		results     = make([]respBody, concurrency)
		statusCodes = make([]int, concurrency)
	)

	for i := 0; i < concurrency; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			<-startGate
			req := httptest.NewRequest(http.MethodPost, "/api/v1/notifications", bytes.NewBufferString(`{"channel":"email"}`))
			req.Header.Set("Idempotency-Key", "order_9821_concurrent_storm")
			rec := httptest.NewRecorder()
			handler.ServeHTTP(rec, req)
			statusCodes[idx] = rec.Code
			_ = json.Unmarshal(rec.Body.Bytes(), &results[idx])
		}(i)
	}

	close(startGate)
	wg.Wait()

	if got := dbInsertCount.Load(); got != 1 {
		t.Fatalf("dbInsertCount = %d, want exactly 1", got)
	}

	var freshCount, dedupCount int
	var firstID string
	for i := 0; i < concurrency; i++ {
		if statusCodes[i] != http.StatusAccepted {
			t.Fatalf("req %d status = %d, want 202", i, statusCodes[i])
		}
		if results[i].NotificationID == "" {
			t.Fatalf("req %d returned empty notification_id", i)
		}
		if firstID == "" {
			firstID = results[i].NotificationID
		} else if results[i].NotificationID != firstID {
			t.Fatalf("req %d notification_id = %q, want %q", i, results[i].NotificationID, firstID)
		}
		if results[i].Deduplicated {
			dedupCount++
		} else {
			freshCount++
		}
	}

	if freshCount != 1 || dedupCount != concurrency-1 {
		t.Fatalf("freshCount=%d dedupCount=%d, want 1 and %d", freshCount, dedupCount, concurrency-1)
	}
}

func TestIdempotency_ReleasesKeyOnClientError(t *testing.T) {
	_, rdb := newTestRedis(t)
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	guard := NewIdempotencyGuard(rdb, 24*time.Hour, logger)

	var callNum atomic.Int32
	downstream := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		n := callNum.Add(1)
		if n == 1 {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		id, _ := NotificationIDFromContext(r.Context())
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusAccepted)
		_ = json.NewEncoder(w).Encode(map[string]any{
			"notification_id": id,
			"status":          "QUEUED",
			"deduplicated":    false,
		})
	})

	handler := guard.Middleware()(downstream)

	// First request fails with 400 — key must be released.
	req1 := httptest.NewRequest(http.MethodPost, "/api/v1/notifications", nil)
	req1.Header.Set("Idempotency-Key", "retry_after_fix_key")
	rec1 := httptest.NewRecorder()
	handler.ServeHTTP(rec1, req1)
	if rec1.Code != http.StatusBadRequest {
		t.Fatalf("first call status = %d, want 400", rec1.Code)
	}

	// Second request with same key succeeds with deduplicated=false.
	req2 := httptest.NewRequest(http.MethodPost, "/api/v1/notifications", nil)
	req2.Header.Set("Idempotency-Key", "retry_after_fix_key")
	rec2 := httptest.NewRecorder()
	handler.ServeHTTP(rec2, req2)
	if rec2.Code != http.StatusAccepted {
		t.Fatalf("second call status = %d, want 202", rec2.Code)
	}

	var body struct {
		Deduplicated bool `json:"deduplicated"`
	}
	_ = json.Unmarshal(rec2.Body.Bytes(), &body)
	if body.Deduplicated {
		t.Fatal("expected deduplicated=false after previous 400 error released the key")
	}
	if exists, _ := rdb.Exists(context.Background(), "idemp:retry_after_fix_key").Result(); exists != 1 {
		t.Fatal("expected idempotency key to be stored in Redis after successful request")
	}
}

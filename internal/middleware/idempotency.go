package middleware

import (
	"context"
	"encoding/json"
	"log/slog"
	"net/http"
	"strings"
	"time"

	"github.com/oklog/ulid/v2"
	"github.com/redis/go-redis/v9"
)

type ctxKey string

const notificationIDCtxKey ctxKey = "idempotency_notification_id"

// WithNotificationID stores a pre-assigned notification ID in context.
func WithNotificationID(ctx context.Context, id string) context.Context {
	return context.WithValue(ctx, notificationIDCtxKey, id)
}

// NotificationIDFromContext extracts the pre-assigned notification ID from context, if present.
func NotificationIDFromContext(ctx context.Context) (string, bool) {
	v, ok := ctx.Value(notificationIDCtxKey).(string)
	return v, ok && v != ""
}

// IdempotencyGuard enforces request deduplication using Redis SET NX EX.
type IdempotencyGuard struct {
	client *redis.Client
	ttl    time.Duration
	logger *slog.Logger
}

// NewIdempotencyGuard creates a new Redis-backed IdempotencyGuard.
func NewIdempotencyGuard(client *redis.Client, ttl time.Duration, logger *slog.Logger) *IdempotencyGuard {
	if ttl <= 0 {
		ttl = 24 * time.Hour
	}
	if logger == nil {
		logger = slog.Default()
	}
	return &IdempotencyGuard{
		client: client,
		ttl:    ttl,
		logger: logger,
	}
}

type statusCapturingWriter struct {
	http.ResponseWriter
	status int
}

func (w *statusCapturingWriter) WriteHeader(code int) {
	w.status = code
	w.ResponseWriter.WriteHeader(code)
}

// Middleware checks Idempotency-Key in Redis using SET idemp:<key> <notification_id> NX EX <ttl>.
// If the key already exists, returns 202 Accepted with deduplicated=true and the original notification_id.
// If downstream fails with status >= 400, the key is deleted so the caller can retry.
func (g *IdempotencyGuard) Middleware() func(http.Handler) http.Handler {
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if g == nil || g.client == nil {
				next.ServeHTTP(w, r)
				return
			}

			rawKey := strings.TrimSpace(r.Header.Get("Idempotency-Key"))
			if rawKey == "" {
				next.ServeHTTP(w, r)
				return
			}

			redisKey := "idemp:" + rawKey
			candidateID := "ntf_" + ulid.Make().String()

			acquired, err := g.client.SetNX(r.Context(), redisKey, candidateID, g.ttl).Result()
			if err != nil {
				g.logger.Warn("redis idempotency SetNX failed; falling back to database guard", "error", err)
				next.ServeHTTP(w, r)
				return
			}

			if !acquired {
				existingID, getErr := g.client.Get(r.Context(), redisKey).Result()
				if getErr != nil {
					g.logger.Warn("redis idempotency Get failed; falling back to database guard", "error", getErr)
					next.ServeHTTP(w, r)
					return
				}
				w.Header().Set("Content-Type", "application/json")
				w.WriteHeader(http.StatusAccepted)
				_ = json.NewEncoder(w).Encode(map[string]any{
					"notification_id": existingID,
					"status":          "QUEUED",
					"deduplicated":    true,
				})
				return
			}

			ctx := WithNotificationID(r.Context(), candidateID)
			sw := &statusCapturingWriter{ResponseWriter: w, status: http.StatusOK}
			next.ServeHTTP(sw, r.WithContext(ctx))

			if sw.status >= http.StatusBadRequest {
				if delErr := g.client.Del(context.Background(), redisKey).Err(); delErr != nil {
					g.logger.Warn("failed to release idempotency key after error response", "error", delErr, "key", redisKey)
				}
			}
		})
	}
}

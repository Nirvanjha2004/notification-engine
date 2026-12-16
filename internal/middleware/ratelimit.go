package middleware

import (
	"context"
	"encoding/json"
	"fmt"
	"math"
	"net"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/redis/go-redis/v9"
)

// tokenBucketLua atomically refills and consumes 1 token from a per-key bucket.
// KEYS[1] = bucket key
// ARGV[1] = rate (tokens per second)
// ARGV[2] = burst (max tokens)
// ARGV[3] = now_ms (current unix timestamp in milliseconds)
// Returns: {allowed (0|1), remaining_tokens_floor, retry_after_ms}
var tokenBucketLua = redis.NewScript(`
local key = KEYS[1]
local rate = tonumber(ARGV[1])
local burst = tonumber(ARGV[2])
local now_ms = tonumber(ARGV[3])

local data = redis.call("HMGET", key, "tokens", "ts")
local tokens = tonumber(data[1])
local last_ts = tonumber(data[2])

if tokens == nil then
  tokens = burst
  last_ts = now_ms
else
  local elapsed_sec = math.max(0, (now_ms - last_ts) / 1000.0)
  tokens = math.min(burst, tokens + elapsed_sec * rate)
  last_ts = now_ms
end

local allowed = 0
local retry_after_ms = 0
if tokens >= 1.0 then
  tokens = tokens - 1.0
  allowed = 1
else
  retry_after_ms = math.ceil(((1.0 - tokens) / rate) * 1000.0)
end

local ttl_sec = math.max(2, math.ceil((burst / rate) * 2))
redis.call("HMSET", key, "tokens", tokens, "ts", last_ts)
redis.call("EXPIRE", key, ttl_sec)

return {allowed, math.floor(tokens), retry_after_ms}
`)

// RateLimiter implements a distributed Redis token-bucket rate limiter.
type RateLimiter struct {
	client *redis.Client
	rps    float64
	burst  int
}

// NewRateLimiter creates a new Redis-backed RateLimiter.
func NewRateLimiter(client *redis.Client, rps float64, burst int) *RateLimiter {
	if rps <= 0 {
		rps = 200
	}
	if burst <= 0 {
		burst = int(math.Ceil(rps))
	}
	return &RateLimiter{
		client: client,
		rps:    rps,
		burst:  burst,
	}
}

// Allow checks whether a single request for key is allowed.
func (rl *RateLimiter) Allow(ctx context.Context, key string) (bool, int, time.Duration, error) {
	redisKey := "ratelimit:" + key
	nowMs := time.Now().UnixMilli()

	res, err := tokenBucketLua.Run(ctx, rl.client, []string{redisKey}, rl.rps, rl.burst, nowMs).Int64Slice()
	if err != nil {
		return false, 0, 0, fmt.Errorf("run token bucket script: %w", err)
	}
	if len(res) != 3 {
		return false, 0, 0, fmt.Errorf("unexpected token bucket script result length: %d", len(res))
	}

	allowed := res[0] == 1
	remaining := int(res[1])
	retryAfter := time.Duration(res[2]) * time.Millisecond
	return allowed, remaining, retryAfter, nil
}

// Middleware returns an HTTP middleware that enforces token-bucket rate limiting per X-API-Key (or client IP).
func (rl *RateLimiter) Middleware() func(http.Handler) http.Handler {
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if rl == nil || rl.client == nil {
				next.ServeHTTP(w, r)
				return
			}

			key := strings.TrimSpace(r.Header.Get("X-API-Key"))
			if key == "" {
				host, _, err := net.SplitHostPort(r.RemoteAddr)
				if err != nil {
					host = r.RemoteAddr
				}
				key = "ip:" + host
			}

			allowed, remaining, retryAfter, err := rl.Allow(r.Context(), key)
			if err != nil {
				// Fail open on transient Redis error so core API remains available.
				next.ServeHTTP(w, r)
				return
			}

			w.Header().Set("X-RateLimit-Limit", strconv.Itoa(rl.burst))
			w.Header().Set("X-RateLimit-Remaining", strconv.Itoa(remaining))

			if !allowed {
				retrySec := int(math.Ceil(retryAfter.Seconds()))
				if retrySec < 1 {
					retrySec = 1
				}
				w.Header().Set("Retry-After", strconv.Itoa(retrySec))
				w.Header().Set("Content-Type", "application/json")
				w.WriteHeader(http.StatusTooManyRequests)
				_ = json.NewEncoder(w).Encode(map[string]string{"error": "rate limit exceeded"})
				return
			}

			next.ServeHTTP(w, r)
		})
	}
}

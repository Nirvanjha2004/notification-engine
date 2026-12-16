package worker

import (
	"math"
	"math/rand/v2"
	"time"
)

// BackoffDelay computes exponential backoff (base * 2^(attempt-1)) plus additive random jitter.
// For base=2s and attempts 1..5, base delays are 2s, 4s, 8s, 16s, 32s.
func BackoffDelay(base time.Duration, attempt int, jitterFactor float64) time.Duration {
	if base <= 0 {
		base = 2 * time.Second
	}
	if attempt < 1 {
		attempt = 1
	}
	if jitterFactor < 0 {
		jitterFactor = 0
	}

	exp := float64(base) * math.Pow(2, float64(attempt-1))
	jitter := exp * jitterFactor * rand.Float64()
	return time.Duration(exp + jitter)
}

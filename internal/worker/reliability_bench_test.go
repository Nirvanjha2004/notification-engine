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

// TestDeliveryReliabilityUnder20PercentOutage measures eventual delivery reliability
// across 100 concurrent notifications when the downstream webhook server fails 20% of
// calls randomly (and replays any DLQ items once recovered).
func TestDeliveryReliabilityUnder20PercentOutage(t *testing.T) {
	var (
		reqCounter atomic.Int64
		outageMode atomic.Bool
	)
	outageMode.Store(true)

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		n := reqCounter.Add(1)
		if outageMode.Load() && n%5 == 0 {
			w.WriteHeader(http.StatusInternalServerError)
			return
		}
		w.WriteHeader(http.StatusOK)
	}))
	t.Cleanup(srv.Close)

	store := newStubWorkerStore()
	pub := &stubPublisher{}
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))

	pool := NewPool(PoolConfig{
		Concurrency:  25,
		Store:        store,
		Publisher:    pub,
		MaxRetries:   5,
		BaseBackoff:  2 * time.Millisecond,
		JitterFactor: 0.1,
		Senders: map[model.Channel]Sender{
			model.ChannelWebhook: NewWebhookSender("bench_secret", 2*time.Second),
		},
		Logger: logger,
	})

	const totalJobs = 100
	jobs := make(chan queue.Job, totalJobs)
	ctx, cancel := context.WithCancel(context.Background())
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		pool.Run(ctx, jobs)
	}()

	for i := 0; i < totalJobs; i++ {
		jobs <- queue.Job{
			NotificationID: "ntf_rel_" + string(rune('0'+i/10)) + string(rune('0'+i%10)),
			Channel:        model.ChannelWebhook,
			Recipient:      srv.URL,
			Body:           "reliability test payload",
			Attempt:        1,
			MaxRetries:     5,
		}
	}
	close(jobs)
	wg.Wait()

	// Recover downstream and replay any items that landed in DLQ.
	outageMode.Store(false)
	replayed := 0
	for _, dlqJob := range pub.dlq {
		dlqJob.Attempt = 1
		if err := pool.ProcessJob(ctx, dlqJob); err == nil {
			replayed++
		}
	}
	cancel()

	delivered := 0
	totalAttempts := 0
	store.mu.Lock()
	for _, st := range store.statuses {
		if st == model.StatusDelivered {
			delivered++
		}
	}
	for _, att := range store.attempts {
		totalAttempts += len(att)
	}
	store.mu.Unlock()

	t.Logf("Reliability benchmark: delivered=%d/%d (%.1f%%), total_attempts=%d, dlq_replayed=%d",
		delivered, totalJobs, float64(delivered)/float64(totalJobs)*100, totalAttempts, replayed)

	if delivered != totalJobs {
		t.Fatalf("expected %d/%d eventual deliveries, got %d", totalJobs, totalJobs, delivered)
	}
}

package worker

import (
	"context"
	"fmt"
	"log/slog"
	"sync"
	"time"

	"github.com/Nirvanjha2004/notification-engine/internal/metrics"
	"github.com/Nirvanjha2004/notification-engine/internal/model"
	"github.com/Nirvanjha2004/notification-engine/internal/queue"
)

// WorkerStore persists notification status transitions and delivery attempts.
type WorkerStore interface {
	UpdateNotificationStatus(ctx context.Context, id string, status model.NotificationStatus, retryCount int) error
	RecordDeliveryAttempt(ctx context.Context, attempt *model.DeliveryAttempt) error
}

// PoolConfig configures a goroutine WorkerPool with exponential backoff and DLQ routing.
type PoolConfig struct {
	Concurrency  int
	Store        WorkerStore
	Publisher    queue.Publisher
	Senders      map[model.Channel]Sender
	Metrics      *metrics.Registry
	MaxRetries   int
	BaseBackoff  time.Duration
	JitterFactor float64
	Logger       *slog.Logger
}

// Pool processes notification jobs concurrently across N goroutines.
type Pool struct {
	concurrency  int
	store        WorkerStore
	publisher    queue.Publisher
	senders      map[model.Channel]Sender
	metrics      *metrics.Registry
	maxRetries   int
	baseBackoff  time.Duration
	jitterFactor float64
	logger       *slog.Logger
}

// NewPool creates a configured WorkerPool.
func NewPool(cfg PoolConfig) *Pool {
	if cfg.Concurrency <= 0 {
		cfg.Concurrency = 50
	}
	if cfg.MaxRetries <= 0 {
		cfg.MaxRetries = 5
	}
	if cfg.BaseBackoff <= 0 {
		cfg.BaseBackoff = 2 * time.Second
	}
	if cfg.JitterFactor < 0 {
		cfg.JitterFactor = 0.2
	}
	if cfg.Logger == nil {
		cfg.Logger = slog.Default()
	}
	return &Pool{
		concurrency:  cfg.Concurrency,
		store:        cfg.Store,
		publisher:    cfg.Publisher,
		senders:      cfg.Senders,
		metrics:      cfg.Metrics,
		maxRetries:   cfg.MaxRetries,
		baseBackoff:  cfg.BaseBackoff,
		jitterFactor: cfg.JitterFactor,
		logger:       cfg.Logger,
	}
}

// Run spawns cfg.Concurrency worker goroutines consuming from jobs until jobs is closed or ctx is cancelled.
func (p *Pool) Run(ctx context.Context, jobs <-chan queue.Job) {
	var wg sync.WaitGroup
	for i := 0; i < p.concurrency; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				select {
				case <-ctx.Done():
					return
				case job, ok := <-jobs:
					if !ok {
						return
					}
					_ = p.ProcessJob(ctx, job)
				}
			}
		}()
	}
	wg.Wait()
}

// ProcessJob executes delivery with exponential backoff + jitter retries and DLQ routing on exhaustion.
func (p *Pool) ProcessJob(ctx context.Context, job queue.Job) error {
	sender, ok := p.senders[job.Channel]
	if !ok {
		return fmt.Errorf("no sender configured for channel %q", job.Channel)
	}

	maxAttempts := job.MaxRetries
	if maxAttempts <= 0 {
		maxAttempts = p.maxRetries
	}
	startAttempt := job.Attempt
	if startAttempt <= 0 {
		startAttempt = 1
	}

	var lastErr error
	for attempt := startAttempt; attempt <= maxAttempts; attempt++ {
		job.Attempt = attempt

		if p.store != nil {
			_ = p.store.UpdateNotificationStatus(ctx, job.NotificationID, model.StatusProcessing, attempt-1)
		}

		start := time.Now()
		statusCode, err := sender.Send(ctx, job)
		elapsed := time.Since(start)
		latencyMs := int(elapsed.Milliseconds())
		p.metrics.ObserveDeliveryDuration(string(job.Channel), elapsed)

		var statusPtr *int
		if statusCode > 0 {
			code := statusCode
			statusPtr = &code
		}

		errMsg := ""
		if err != nil {
			errMsg = err.Error()
		}

		if p.store != nil {
			_ = p.store.RecordDeliveryAttempt(ctx, &model.DeliveryAttempt{
				NotificationID:     job.NotificationID,
				AttemptNumber:      attempt,
				ProviderStatusCode: statusPtr,
				ErrorMessage:       errMsg,
				LatencyMs:          latencyMs,
			})
		}

		if err == nil {
			if p.store != nil {
				_ = p.store.UpdateNotificationStatus(ctx, job.NotificationID, model.StatusDelivered, attempt-1)
			}
			p.metrics.IncDelivered(string(job.Channel), "delivered")
			p.logger.Info("notification delivered",
				"notification_id", job.NotificationID,
				"channel", job.Channel,
				"attempt", attempt,
				"latency_ms", latencyMs,
			)
			return nil
		}

		lastErr = err
		p.logger.Warn("delivery attempt failed",
			"notification_id", job.NotificationID,
			"channel", job.Channel,
			"attempt", attempt,
			"max_attempts", maxAttempts,
			"status_code", statusCode,
			"error", err,
		)

		if attempt < maxAttempts {
			p.metrics.IncRetry(string(job.Channel))
			delay := BackoffDelay(p.baseBackoff, attempt, p.jitterFactor)
			timer := time.NewTimer(delay)
			select {
			case <-ctx.Done():
				timer.Stop()
				return ctx.Err()
			case <-timer.C:
			}
		}
	}

	// Exhausted all retries -> mark FAILED_DLQ and route to Dead-Letter Queue.
	p.metrics.IncDelivered(string(job.Channel), "failed_dlq")
	if p.store != nil {
		_ = p.store.UpdateNotificationStatus(ctx, job.NotificationID, model.StatusFailedDLQ, maxAttempts)
	}
	if p.publisher != nil {
		if dlqErr := p.publisher.PublishDLQ(ctx, job); dlqErr != nil {
			p.logger.Error("failed to publish exhausted job to DLQ",
				"notification_id", job.NotificationID,
				"error", dlqErr,
			)
		}
	}
	p.logger.Error("notification moved to DLQ after exhausting retries",
		"notification_id", job.NotificationID,
		"channel", job.Channel,
		"attempts", maxAttempts,
	)
	return lastErr
}

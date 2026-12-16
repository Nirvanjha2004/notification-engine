package worker

import (
	"context"
	"fmt"
	"log/slog"
	"sync"
	"time"

	"github.com/Nirvanjha2004/notification-engine/internal/model"
	"github.com/Nirvanjha2004/notification-engine/internal/queue"
)

// WorkerStore persists notification status transitions and delivery attempts.
type WorkerStore interface {
	UpdateNotificationStatus(ctx context.Context, id string, status model.NotificationStatus, retryCount int) error
	RecordDeliveryAttempt(ctx context.Context, attempt *model.DeliveryAttempt) error
}

// PoolConfig configures a goroutine WorkerPool.
type PoolConfig struct {
	Concurrency int
	Store       WorkerStore
	Senders     map[model.Channel]Sender
	Logger      *slog.Logger
}

// Pool processes notification jobs concurrently across N goroutines.
type Pool struct {
	concurrency int
	store       WorkerStore
	senders     map[model.Channel]Sender
	logger      *slog.Logger
}

// NewPool creates a configured WorkerPool.
func NewPool(cfg PoolConfig) *Pool {
	if cfg.Concurrency <= 0 {
		cfg.Concurrency = 50
	}
	if cfg.Logger == nil {
		cfg.Logger = slog.Default()
	}
	return &Pool{
		concurrency: cfg.Concurrency,
		store:       cfg.Store,
		senders:     cfg.Senders,
		logger:      cfg.Logger,
	}
}

// Run spawns cfg.Concurrency worker goroutines consuming from jobs until jobs is closed or ctx is cancelled.
func (p *Pool) Run(ctx context.Context, jobs <-chan queue.Job) {
	var wg sync.WaitGroup
	for i := 0; i < p.concurrency; i++ {
		wg.Add(1)
		go func(workerID int) {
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
		}(i + 1)
	}
	wg.Wait()
}

// ProcessJob executes a single delivery attempt for a job.
func (p *Pool) ProcessJob(ctx context.Context, job queue.Job) error {
	sender, ok := p.senders[job.Channel]
	if !ok {
		return fmt.Errorf("no sender configured for channel %q", job.Channel)
	}

	attemptNum := job.Attempt
	if attemptNum <= 0 {
		attemptNum = 1
	}

	if p.store != nil {
		_ = p.store.UpdateNotificationStatus(ctx, job.NotificationID, model.StatusProcessing, attemptNum-1)
	}

	start := time.Now()
	statusCode, err := sender.Send(ctx, job)
	latencyMs := int(time.Since(start).Milliseconds())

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
			AttemptNumber:      attemptNum,
			ProviderStatusCode: statusPtr,
			ErrorMessage:       errMsg,
			LatencyMs:          latencyMs,
		})
	}

	if err != nil {
		p.logger.Warn("delivery attempt failed",
			"notification_id", job.NotificationID,
			"channel", job.Channel,
			"attempt", attemptNum,
			"status_code", statusCode,
			"error", err,
		)
		return err
	}

	if p.store != nil {
		_ = p.store.UpdateNotificationStatus(ctx, job.NotificationID, model.StatusDelivered, attemptNum-1)
	}
	p.logger.Info("notification delivered",
		"notification_id", job.NotificationID,
		"channel", job.Channel,
		"latency_ms", latencyMs,
	)
	return nil
}

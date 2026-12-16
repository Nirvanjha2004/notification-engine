package main

import (
	"context"
	"encoding/json"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"sync"
	"syscall"
	"time"

	"github.com/Nirvanjha2004/notification-engine/internal/config"
	"github.com/Nirvanjha2004/notification-engine/internal/db"
	"github.com/Nirvanjha2004/notification-engine/internal/metrics"
	"github.com/Nirvanjha2004/notification-engine/internal/model"
	"github.com/Nirvanjha2004/notification-engine/internal/queue"
	"github.com/Nirvanjha2004/notification-engine/internal/repository"
	"github.com/Nirvanjha2004/notification-engine/internal/worker"
)

func main() {
	cfg := config.Load()
	logger := slog.New(slog.NewJSONHandler(os.Stdout, nil))

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	pool, err := db.Connect(ctx, cfg.DatabaseURL, cfg.DBMaxConns)
	if err != nil {
		logger.Error("failed to connect to PostgreSQL", "error", err)
		os.Exit(1)
	}
	defer pool.Close()

	rmq, err := queue.Connect(cfg.RabbitMQURL)
	if err != nil {
		logger.Error("failed to connect to RabbitMQ", "error", err)
		os.Exit(1)
	}
	defer func() { _ = rmq.Close() }()

	metricsReg := metrics.NewRegistry()
	go func() {
		mux := http.NewServeMux()
		mux.Handle("/metrics", metricsReg.Handler())
		mux.HandleFunc("/healthz", func(w http.ResponseWriter, _ *http.Request) {
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte(`{"status":"ok"}`))
		})
		metricsSrv := &http.Server{Addr: ":9091", Handler: mux, ReadHeaderTimeout: 5 * time.Second}
		logger.Info("worker metrics server listening", "addr", metricsSrv.Addr)
		if err := metricsSrv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			logger.Warn("worker metrics server stopped", "error", err)
		}
	}()

	store := repository.NewPostgresStore(pool)
	workerPool := worker.NewPool(worker.PoolConfig{
		Concurrency:  cfg.WorkerConcurrency,
		Store:        store,
		Publisher:    rmq,
		Metrics:      metricsReg,
		MaxRetries:   5,
		BaseBackoff:  2 * time.Second,
		JitterFactor: 0.2,
		Senders: map[model.Channel]worker.Sender{
			model.ChannelEmail:   worker.NewSMTPSender(cfg.SMTPHost, cfg.SMTPFrom),
			model.ChannelSMS:     worker.NewSMSSender(cfg.SMSGatewayURL, 3*time.Second),
			model.ChannelWebhook: worker.NewWebhookSender(cfg.WebhookSecret, 3*time.Second),
		},
		Logger: logger,
	})

	jobs := make(chan queue.Job, cfg.WorkerConcurrency*2)
	queues := []string{queue.EmailQueueName, queue.SMSQueueName, queue.WebhookQueueName}

	var consumerWG sync.WaitGroup
	for _, qName := range queues {
		deliveries, err := rmq.Consume(qName, cfg.WorkerConcurrency)
		if err != nil {
			logger.Error("failed to consume queue", "queue", qName, "error", err)
			os.Exit(1)
		}
		consumerWG.Add(1)
		go func(name string) {
			defer consumerWG.Done()
			for {
				select {
				case <-ctx.Done():
					return
				case d, ok := <-deliveries:
					if !ok {
						return
					}
					var job queue.Job
					if err := json.Unmarshal(d.Body, &job); err != nil {
						logger.Error("invalid job payload; nacking", "queue", name, "error", err)
						_ = d.Nack(false, false)
						continue
					}
					select {
					case jobs <- job:
						_ = d.Ack(false)
					case <-ctx.Done():
						_ = d.Nack(false, true)
						return
					}
				}
			}
		}(qName)
	}

	logger.Info("worker pool started", "concurrency", cfg.WorkerConcurrency, "queues", queues)
	go func() {
		consumerWG.Wait()
		close(jobs)
	}()

	workerPool.Run(ctx, jobs)
	logger.Info("worker pool stopped cleanly")
}

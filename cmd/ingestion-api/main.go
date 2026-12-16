package main

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/Nirvanjha2004/notification-engine/internal/api"
	"github.com/Nirvanjha2004/notification-engine/internal/config"
	"github.com/Nirvanjha2004/notification-engine/internal/db"
	"github.com/Nirvanjha2004/notification-engine/internal/metrics"
	appmw "github.com/Nirvanjha2004/notification-engine/internal/middleware"
	"github.com/Nirvanjha2004/notification-engine/internal/queue"
	"github.com/Nirvanjha2004/notification-engine/internal/repository"
	"github.com/Nirvanjha2004/notification-engine/internal/template"
	"github.com/Nirvanjha2004/notification-engine/internal/templatesvc"
	"github.com/redis/go-redis/v9"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

func main() {
	cfg := config.Load()
	logger := newLogger(cfg.LogLevel)

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	pool, err := db.Connect(ctx, cfg.DatabaseURL, cfg.DBMaxConns)
	if err != nil {
		logger.Error("failed to connect to PostgreSQL", "error", err)
		os.Exit(1)
	}
	defer pool.Close()

	if err := db.RunMigrations(ctx, pool); err != nil {
		logger.Error("failed to run database migrations", "error", err)
		os.Exit(1)
	}
	logger.Info("database connected and migrations applied")

	rdb := redis.NewClient(&redis.Options{Addr: cfg.RedisAddr})
	defer func() { _ = rdb.Close() }()
	if err := rdb.Ping(ctx).Err(); err != nil {
		logger.Warn("redis not reachable at startup; protection gate will fail-open until redis is up", "addr", cfg.RedisAddr, "error", err)
	} else {
		logger.Info("redis connected", "addr", cfg.RedisAddr)
	}

	var handlerOpts []api.HandlerOption

	if cfg.TemplateServiceAddr != "" {
		grpcConn, err := grpc.NewClient(cfg.TemplateServiceAddr, grpc.WithTransportCredentials(insecure.NewCredentials()))
		if err != nil {
			logger.Warn("failed to dial template-svc; falling back to local renderer", "addr", cfg.TemplateServiceAddr, "error", err)
		} else {
			defer func() { _ = grpcConn.Close() }()
			handlerOpts = append(handlerOpts, api.WithTemplateClient(templatesvc.NewClient(grpcConn)))
			logger.Info("template-svc gRPC client configured", "addr", cfg.TemplateServiceAddr)
		}
	}

	if cfg.RabbitMQURL != "" {
		rmq, err := queue.Connect(cfg.RabbitMQURL)
		if err != nil {
			logger.Warn("rabbitmq not reachable at startup; notifications will persist to DB only", "error", err)
		} else {
			defer func() { _ = rmq.Close() }()
			handlerOpts = append(handlerOpts, api.WithPublisher(rmq))
			logger.Info("rabbitmq publisher connected")
		}
	}

	metricsReg := metrics.NewRegistry()
	handlerOpts = append(handlerOpts, api.WithMetrics(metricsReg))

	store := repository.NewPostgresStore(pool)
	renderer := template.NewLocalRenderer()
	handler := api.NewHandler(store, renderer, logger, handlerOpts...)
	router := api.NewRouter(handler, logger, api.RouterOptions{
		RateLimiter:      appmw.NewRateLimiter(rdb, cfg.RateLimitRPS, cfg.RateLimitBurst),
		IdempotencyGuard: appmw.NewIdempotencyGuard(rdb, cfg.IdempotencyTTL, logger),
		Metrics:          metricsReg,
	})

	srv := &http.Server{
		Addr:              ":" + cfg.HTTPPort,
		Handler:           router,
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       15 * time.Second,
		WriteTimeout:      30 * time.Second,
		IdleTimeout:       60 * time.Second,
	}

	errCh := make(chan error, 1)
	go func() {
		logger.Info("ingestion-api listening", "addr", srv.Addr)
		if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			errCh <- err
		}
	}()

	select {
	case <-ctx.Done():
		logger.Info("shutdown signal received")
	case err := <-errCh:
		logger.Error("server error", "error", err)
		os.Exit(1)
	}

	shutdownCtx, cancel := context.WithTimeout(context.Background(), cfg.ShutdownTimeout)
	defer cancel()
	if err := srv.Shutdown(shutdownCtx); err != nil {
		logger.Error("graceful shutdown failed", "error", err)
		os.Exit(1)
	}
	logger.Info("ingestion-api stopped cleanly")
}

func newLogger(level string) *slog.Logger {
	var lvl slog.Level
	switch strings.ToLower(level) {
	case "debug":
		lvl = slog.LevelDebug
	case "warn":
		lvl = slog.LevelWarn
	case "error":
		lvl = slog.LevelError
	default:
		lvl = slog.LevelInfo
	}
	return slog.New(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{Level: lvl}))
}

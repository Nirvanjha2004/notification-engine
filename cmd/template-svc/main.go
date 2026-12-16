package main

import (
	"context"
	"log/slog"
	"net"
	"os"
	"os/signal"
	"syscall"

	"github.com/Nirvanjha2004/notification-engine/internal/config"
	"github.com/Nirvanjha2004/notification-engine/internal/db"
	"github.com/Nirvanjha2004/notification-engine/internal/repository"
	"github.com/Nirvanjha2004/notification-engine/internal/template"
	"github.com/Nirvanjha2004/notification-engine/internal/templatesvc"
	"google.golang.org/grpc"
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

	if err := db.RunMigrations(ctx, pool); err != nil {
		logger.Error("failed to run migrations", "error", err)
		os.Exit(1)
	}

	lis, err := net.Listen("tcp", ":"+cfg.TemplateServicePort)
	if err != nil {
		logger.Error("failed to listen", "port", cfg.TemplateServicePort, "error", err)
		os.Exit(1)
	}

	grpcServer := grpc.NewServer()
	store := repository.NewPostgresStore(pool)
	templatesvc.RegisterTemplateServiceServer(grpcServer, templatesvc.NewServer(store, template.NewLocalRenderer()))

	go func() {
		<-ctx.Done()
		logger.Info("shutting down template-svc gRPC server")
		grpcServer.GracefulStop()
	}()

	logger.Info("template-svc gRPC listening", "addr", lis.Addr().String())
	if err := grpcServer.Serve(lis); err != nil {
		logger.Error("gRPC server error", "error", err)
		os.Exit(1)
	}
}

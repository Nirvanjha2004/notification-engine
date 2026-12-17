# Changelog

All notable changes, TDD milestones, and fixes across all 5 phases are documented here.

## [Benchmarks] — Live Load Test, Container Sizes & Resume Metrics
### Added
- `loadtest/k6_resume_benchmark.js`: Live 5,000-request / 500-key duplicate retry storm + 100-VU sustained throughput benchmark.
- `internal/worker/reliability_bench_test.go`: 100-job reliability benchmark under 20% simulated downstream HTTP 500 outages.
- `docs/BENCHMARKS.md`: Verified benchmark report with raw outputs, Docker image sizes, and ready-to-use resume bullet points.
- Added Verified Benchmarks summary table to `README.md`.

## [Docs] — Metrics & Observability Documentation
### Added
- `docs/METRICS.md`: Full Prometheus metrics catalog, sample exposition output, Grafana/alerting PromQL queries, and verification/benchmarking table.
- Added an Observability & Metrics summary section to `README.md` linking to `docs/METRICS.md`.

## [Phase 5] — Docker, Kubernetes, Observability & k6 Load Testing
### Added
- `internal/metrics`: Prometheus registry exposing `notifications_ingested_total`, `notifications_delivered_total`, `notification_retries_total`, and `delivery_duration_seconds` on `/metrics`.
- Multi-stage distroless Dockerfiles (`deploy/docker/Dockerfile.ingestion-api`, `Dockerfile.template-svc`, `Dockerfile.worker`) using `golang:1.24-alpine` -> `gcr.io/distroless/static-debian12:nonroot`.
- Kubernetes manifests (`k8s/`): Namespace, ConfigMap, Secret, Deployments with liveness/readiness probes, Services, and `HorizontalPodAutoscaler` (`worker-hpa`, 2–10 replicas at 70% CPU).
- `deploy/prometheus/prometheus.yml` scrape configuration and `loadtest/k6_loadtest.js` throughput + duplicate storm benchmark script.
- TDD test suite in `internal/metrics/metrics_test.go`.

## [Phase 4] — Fault Tolerance (Exponential Backoff, DLQ & Replay)
### Added
- `internal/worker/retry.go`: `BackoffDelay` implementing exponential backoff (`2s, 4s, 8s, 16s, 32s`) with additive random jitter.
- `internal/worker/pool.go`: Retry loop up to `MaxRetries` (default 5), recording every attempt in `delivery_attempts`, and routing exhausted jobs to RabbitMQ DLX/DLQ with Postgres status `FAILED_DLQ`.
- `POST /api/v1/notifications/{notification_id}/replay` endpoint resetting `FAILED_DLQ` records to `QUEUED` and republishing to `notifications.topic`.
- TDD test suites in `internal/worker/retry_test.go` and `internal/api/replay_test.go`.

## [Phase 3] — Microservices Split (gRPC Template Service & RabbitMQ Workers)
### Added
- `proto/template/v1/template.proto` and `internal/templatesvc`: gRPC `TemplateService` (`RenderTemplate` RPC) server & client.
- `internal/queue/rabbitmq.go`: Topic exchange (`notifications.topic`), DLX/DLQ topology, channel queues (`email_queue`, `sms_queue`, `webhook_queue`), publisher & consumer.
- `internal/worker`: Configurable goroutine worker pool with `SMTPSender` (MailHog), `SMSSender` (HTTP gateway), and `WebhookSender` (`HMAC-SHA256` `X-Webhook-Signature`).
- Wired `cmd/template-svc/main.go`, `cmd/worker/main.go`, and `cmd/ingestion-api/main.go`.
- TDD test suites in `internal/templatesvc/templatesvc_test.go`, `internal/queue/queue_test.go`, and `internal/worker/worker_test.go`.
### Fixed
- Removed duplicate `UpdateNotificationStatus`/`RecordDeliveryAttempt` method definitions introduced during repository edit in `internal/repository/repository.go`.
- Ran `go mod tidy` to populate transitive `go.sum` entries (`github.com/jackc/puddle/v2`, `golang.org/x/sync`) for clean offline/sandbox builds.

## [Phase 2] — Redis Protection Gate (Idempotency & Rate Limiting)
### Added
- `internal/middleware/ratelimit.go`: Distributed Redis Lua token-bucket rate limiter per `X-API-Key` (with `429 Too Many Requests`, `Retry-After`, and `X-RateLimit-*` headers).
- `internal/middleware/idempotency.go`: Atomic Redis `SET idemp:<key> <notification_id> NX EX 86400` guard with context ID propagation and automatic key release on `>= 400` responses.
- TDD concurrency test suites (`internal/middleware/middleware_test.go` and `internal/api/handlers_test.go`) verifying 50 simultaneous duplicate requests create exactly 1 record and return 49 `deduplicated: true` responses.

## [Phase 1] — Core Ingestion API, Database & Local Setup
### Added
- Go repository layout (`cmd/ingestion-api`, `cmd/template-svc`, `cmd/worker`, `internal/...`).
- `docker-compose.yml` for PostgreSQL 16, Redis 7, RabbitMQ 3.13, and MailHog.
- Embedded SQL migrations (`migrations/000001_init.up.sql` / `.down.sql`) for `templates`, `notifications`, and `delivery_attempts`.
- REST endpoints (`POST/GET /api/v1/templates`, `POST/GET /api/v1/notifications`, `/healthz`, `/readyz`) and unit tests.

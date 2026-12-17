# Multi-Channel Notification & Webhook Delivery Engine

A Go microservices platform for asynchronous, reliable delivery of **Email**, **SMS**, and **Webhook** notifications with Redis idempotency, token-bucket rate limiting, gRPC template rendering, RabbitMQ worker pools, exponential backoff + jitter, dead-letter queue replay, Prometheus observability, Docker multi-stage builds, and Kubernetes HPA autoscaling.

See [`PRD.md`](./PRD.md) for the full product requirements and [`architecture.png`](./architecture.png) for the system diagram. See [`CHANGELOG.md`](./CHANGELOG.md) for phase-by-phase delivery notes and fixes.

## Implementation Status

- [x] **Phase 1:** Core Ingestion API, PostgreSQL schema & migrations, Docker Compose local infrastructure (`PostgreSQL`, `Redis`, `RabbitMQ`, `MailHog`)
- [x] **Phase 2:** Redis Protection Gate (Atomic `SET NX EX` Idempotency & Lua Token-Bucket Rate Limiting)
- [x] **Phase 3:** Microservices Split (gRPC `TemplateService` + RabbitMQ Topic Exchange + Concurrent Go Goroutine Workers)
- [x] **Phase 4:** Fault Tolerance (Exponential Backoff + Jitter, Dead-Letter Queue, and `POST /api/v1/notifications/{id}/replay`)
- [x] **Phase 5:** Multi-stage Distroless Dockerfiles, Kubernetes Manifests (with Worker HPA), Prometheus `/metrics`, and `k6` Load Test Script

## Project Structure

```text
.
├── cmd/
│   ├── ingestion-api/   # Public REST Ingestion API (:8080, /metrics, /healthz, /readyz)
│   ├── template-svc/    # Internal gRPC Template Microservice (:50051)
│   └── worker/          # Concurrent RabbitMQ Delivery Workers (:9091/metrics)
├── internal/
│   ├── api/             # Chi HTTP router, handlers, replay endpoint, and tests
│   ├── config/          # Environment configuration loader
│   ├── db/              # PostgreSQL pgxpool connection & embedded migration runner
│   ├── metrics/         # Prometheus counters & histograms
│   ├── middleware/      # Redis Lua token-bucket rate limiter & SET NX idempotency guard
│   ├── model/           # Domain models (Template, Notification, DeliveryAttempt)
│   ├── queue/           # RabbitMQ topic exchange, DLX/DLQ topology, publisher & consumer
│   ├── repository/      # PostgreSQL repositories
│   ├── template/        # {{variable}} placeholder renderer
│   ├── templatesvc/     # gRPC TemplateService server & client
│   └── worker/          # Goroutine worker pool, SMTP/SMS/Webhook HMAC senders, backoff+DLQ
├── proto/template/v1/   # template.proto gRPC contract
├── migrations/          # SQL schema migrations (000001_init.up.sql / .down.sql)
├── deploy/
│   ├── docker/          # Multi-stage distroless Dockerfiles for all 3 services
│   └── prometheus/      # Prometheus scrape config
├── k8s/                 # Kubernetes Deployments, Services, ConfigMap, Secret, and Worker HPA
├── loadtest/            # k6 load-testing & duplicate retry-storm script
├── docker-compose.yml   # Local Postgres, Redis, RabbitMQ, and MailHog
└── PRD.md               # Product Requirements Document
```

## Quick Start (Local)

### 1. Start local infrastructure
```bash
docker compose up -d
```
- **PostgreSQL:** `localhost:5432` (`notify` / `notify_secret`, DB: `notifications`)
- **Redis:** `localhost:6379`
- **RabbitMQ:** `localhost:5672` (Management UI: http://localhost:15672 — `guest` / `guest`)
- **MailHog:** SMTP `localhost:1025` (Web UI: http://localhost:8025)

### 2. Run the 3 microservices
```bash
# Terminal 1 — gRPC Template Microservice (:50051)
go run ./cmd/template-svc

# Terminal 2 — Ingestion API (:8080)
TEMPLATE_SVC_ADDR=localhost:50051 go run ./cmd/ingestion-api

# Terminal 3 — Concurrent Delivery Worker Pool (50 goroutines, :9091/metrics)
go run ./cmd/worker
```

### 3. Core API Endpoints

| Method & Path | Description |
| :--- | :--- |
| `POST /api/v1/templates` | Create or update a reusable message template |
| `GET /api/v1/templates` | List all templates |
| `GET /api/v1/templates/{template_id}` | Fetch a template by ID |
| `POST /api/v1/notifications` | Queue a notification (`202 Accepted`, supports `X-API-Key` & `Idempotency-Key`) |
| `GET /api/v1/notifications/{notification_id}` | Inspect notification status and `delivery_attempts` history |
| `POST /api/v1/notifications/{notification_id}/replay` | Re-queue a `FAILED_DLQ` notification |
| `GET /healthz`, `GET /readyz`, `GET /metrics` | Liveness, readiness, and Prometheus metrics |

### 4. Run All Tests (TDD Suite)
```bash
go test -v ./...
```

### 5. Build Multi-Stage Distroless Docker Images
```bash
docker build -f deploy/docker/Dockerfile.ingestion-api -t notification-engine/ingestion-api:latest .
docker build -f deploy/docker/Dockerfile.template-svc -t notification-engine/template-svc:latest .
docker build -f deploy/docker/Dockerfile.worker -t notification-engine/worker:latest .
```

### 6. Deploy to Kubernetes (kind / Minikube)
```bash
kubectl apply -f k8s/namespace.yaml
kubectl apply -f k8s/
```

### 7. Run k6 Load Test
```bash
k6 run loadtest/k6_loadtest.js
```

## Observability & Metrics

Both `ingestion-api` (`:8080/metrics`) and `worker` (`:9091/metrics`) expose Prometheus metrics:

| Metric | Type | Labels | Purpose |
| :--- | :--- | :--- | :--- |
| `notifications_ingested_total` | Counter | `channel`, `deduplicated` | Accepted notifications & duplicate retry blocks |
| `notifications_delivered_total` | Counter | `channel`, `status` | Terminal delivery outcomes (`delivered`, `failed_dlq`) |
| `notification_retries_total` | Counter | `channel` | Exponential backoff retry attempts |
| `delivery_duration_seconds` | Histogram | `channel` | Downstream provider delivery latency |

See [`docs/METRICS.md`](./docs/METRICS.md) for the complete metrics catalog, PromQL dashboard queries, and verification/benchmarking targets.

## Verified Benchmarks

Measured locally against live **PostgreSQL 16 + Redis 7 + RabbitMQ 3.13** using `k6`, `go test`, and `docker build` (full report & resume bullets in [`docs/BENCHMARKS.md`](./docs/BENCHMARKS.md)):

| Metric | Verified Result |
| :--- | :--- |
| **Zero Duplicate Deliveries (5,000-req Retry Storm)** | **0.00% duplicates** (`500` unique rows in Postgres, `4,500` deduplicated in Redis in `2.4s`, **~2,083 req/sec**) |
| **Sustained End-to-End Throughput (100 VUs)** | **1,520 req/sec** (`27,798 / 27,798` requests succeeded, **0.00% failure rate**) |
| **Delivery Reliability Under 20% Outages** | **100.0% eventual delivery** (`100/100` delivered across `124` attempts via exponential backoff + jitter) |
| **Multi-Stage Distroless Container Size** | **26.1 MB** (`worker`), **28.5 MB** (`template-svc`), **45.5 MB** (`ingestion-api`) — up to **96.8% smaller** than standard `golang` (~820 MB) |

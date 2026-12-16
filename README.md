# Multi-Channel Notification & Webhook Delivery Engine

A Go microservices platform for asynchronous, reliable delivery of **Email**, **SMS**, and **Webhook** notifications with idempotency, rate limiting, exponential backoff, and dead-letter queue replay.

See [`PRD.md`](./PRD.md) for the full product requirements, architecture diagram ([`architecture.png`](./architecture.png)), and 5-phase build roadmap.

## Implementation Status

- [x] **Phase 1:** Core Ingestion API, PostgreSQL schema & migrations, Docker Compose local infrastructure (`PostgreSQL`, `Redis`, `RabbitMQ`, `MailHog`)
- [x] **Phase 2:** Redis Protection Gate (Idempotency & Token-Bucket Rate Limiting)
- [x] **Phase 3:** Microservices Split (gRPC Template Service + RabbitMQ Goroutine Workers)
- [ ] **Phase 4:** Fault Tolerance (Exponential Backoff + Dead-Letter Queue + Replay)
- [ ] **Phase 5:** Multi-stage Dockerfiles, Kubernetes (HPA), Prometheus/Grafana, k6 Benchmarks

## Project Structure

```text
.
├── cmd/
│   ├── ingestion-api/   # Public REST Ingestion API (Phase 1)
│   ├── template-svc/    # gRPC Template Microservice (Phase 3)
│   └── worker/          # Concurrent RabbitMQ Delivery Workers (Phase 3)
├── internal/
│   ├── api/             # Chi HTTP router, handlers, and tests
│   ├── config/          # Environment configuration loader
│   ├── db/              # PostgreSQL connection pool & embedded migration runner
│   ├── model/           # Domain models (Template, Notification, DeliveryAttempt)
│   ├── repository/      # PostgreSQL repositories
│   └── template/        # Template renderer ({{variable}} substitution)
├── migrations/          # SQL schema migrations (000001_init.up.sql / .down.sql)
├── docker-compose.yml   # Local Postgres, Redis, RabbitMQ, and MailHog
├── .env.example         # Sample environment variables
└── PRD.md               # Product Requirements Document
```

## Quick Start (Phase 1)

### 1. Start local infrastructure

```bash
docker compose up -d
```

Services started:
- **PostgreSQL:** `localhost:5432` (`notify` / `notify_secret`, DB: `notifications`)
- **Redis:** `localhost:6379`
- **RabbitMQ:** `localhost:5672` (Management UI: http://localhost:15672 — `guest` / `guest`)
- **MailHog:** SMTP `localhost:1025` (Web UI: http://localhost:8025)

### 2. Run the Ingestion API

```bash
go run ./cmd/ingestion-api
```

Migrations run automatically on startup. The API listens on `http://localhost:8080`.

### 3. Try the API

**Create a template:**
```bash
curl -X POST http://localhost:8080/api/v1/templates \
  -H "Content-Type: application/json" \
  -d '{
    "id": "payment_success_v1",
    "name": "Payment Success Webhook",
    "channel": "webhook",
    "subject_template": "Payment Received - {{txn_id}}",
    "body_template": "Hello {{user_name}}, your payment of {{amount}} ({{txn_id}}) succeeded."
  }'
```

**Queue a notification (`202 Accepted`):**
```bash
curl -X POST http://localhost:8080/api/v1/notifications \
  -H "Content-Type: application/json" \
  -H "X-API-Key: client_live_key_123" \
  -H "Idempotency-Key: order_9821_payment_alert" \
  -d '{
    "channel": "webhook",
    "recipient": "https://partner-app.com/webhooks/payment",
    "template_id": "payment_success_v1",
    "variables": {
      "user_name": "Rahul",
      "amount": "INR 2,500",
      "txn_id": "TXN_99812"
    }
  }'
```

**Check notification status & delivery attempts:**
```bash
curl http://localhost:8080/api/v1/notifications/<notification_id>
```

### 4. Run Tests

```bash
go test -v -race ./...
```

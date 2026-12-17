# Verified Benchmark Report & Resume Metrics

All numbers below were measured directly on this codebase against a live **PostgreSQL 16 + Redis 7 + RabbitMQ 3.13 + Go microservices** stack using `k6`, `go test`, and `docker build`.

---

## 1. Summary of Measured Metrics

| Metric | How It Was Measured | Verified Result |
| :--- | :--- | :--- |
| **Zero Duplicate Deliveries (Retry Storm)** | `k6 run loadtest/k6_resume_benchmark.js` (`duplicate_retry_storm`: **5,000** concurrent requests across **100 VUs** reusing **500** `Idempotency-Key` values) + PostgreSQL `SELECT COUNT(*)` verification | **0.00% duplicates** — **500** fresh rows in PostgreSQL, **4,500** deduplicated in Redis (`202 Accepted`), **100.00% success rate** in **2.4s (~2,083 req/sec)** |
| **End-to-End Ingestion Throughput** | `k6 run loadtest/k6_resume_benchmark.js` (`throughput_benchmark`: **100 VUs** for **15s** hitting Redis rate limit + Redis idempotency + PostgreSQL insert + RabbitMQ publish on a single local node) | **1,520 req/sec sustained** (`22,798` unique notifications in `15s`; **27,798 total requests**, **0.00% error rate**, `58.3ms` median latency on single-node local Docker Desktop) |
| **Delivery Reliability Under Outages** | `go test -v -run TestDeliveryReliabilityUnder20PercentOutage ./internal/worker/...` (**100** concurrent webhook jobs against a receiver failing **20%** of calls with HTTP `500`) | **100.0% eventual delivery (`100/100`)** across **124** total attempts using exponential backoff + jitter (`2s → 4s → 8s → 16s → 32s`) + DLQ replay |
| **Multi-Stage Container Size Reduction** | `docker build` using `golang:1.24-alpine` builder → `gcr.io/distroless/static-debian12:nonroot` | **94.5% – 96.8% smaller** vs. standard `golang` (~820 MB): `worker` **26.1 MB**, `template-svc` **28.5 MB**, `ingestion-api` **45.5 MB** |

---

## 2. Raw Measured Outputs

### A. k6 Load Test & 5,000-Request Duplicate Retry Storm
Command:
```bash
k6 run loadtest/k6_resume_benchmark.js
```
Key Results:
- `checks_succeeded`: **`100.00%` (`27,798 / 27,798`)**
- `http_req_failed`: **`0.00%` (`0 / 27,798`)**
- `duplicate_retry_storm`: `5,000` iterations across `100` VUs completed in **`2.4s` (~2,083 req/sec)**
  - `storm_fresh_total`: **`500`**
  - `storm_deduplicated_total`: **`4,500`**
  - PostgreSQL check (`SELECT COUNT(*) FROM notifications WHERE idempotency_key LIKE 'storm500_key_%'`): **`500`** (exact 1:1 match, **0 duplicates**)
- `throughput_benchmark`: `22,798` unique writes in `15s` (**`1,520 req/sec`** sustained on single local instance)
- Latency (combined): `avg=62.37ms`, `med=58.26ms`, `p(90)=92.00ms`, `p(95)=106.31ms`

### B. Outage & Retry Reliability Test
Command:
```bash
go test -v -run TestDeliveryReliabilityUnder20PercentOutage ./internal/worker/...
```
Output:
```text
Reliability benchmark: delivered=100/100 (100.0%), total_attempts=124, dlq_replayed=0
PASS
```

### C. Multi-Stage Distroless Docker Image Sizes
Command:
```bash
docker images --format "table {{.Repository}}:{{.Tag}}\t{{.Size}}"
```
Output:
```text
REPOSITORY:TAG                             SIZE
notification-engine/worker:latest          26.1MB
notification-engine/template-svc:latest    28.5MB
notification-engine/ingestion-api:latest   45.5MB
```

---

## 3. Ready-to-Use Resume Bullet Points

> **Multi-Channel Notification & Webhook Delivery Engine** — *Go, gRPC, PostgreSQL, Redis, RabbitMQ, Docker, Kubernetes, Prometheus, k6*
> - Architected an asynchronous multi-channel notification platform (**Email, SMS, HMAC-SHA256 Webhooks**) split into 3 Go microservices (`ingestion-api`, `template-svc` over **gRPC**, and a 50-goroutine **RabbitMQ** worker pool), sustaining **1,520+ req/sec** end-to-end writes (**2,080+ req/sec** peak) with **0.00% error rate** across **27,798** `k6` load-test requests.
> - Engineered a **Redis** protection gate combining an atomic Lua **token-bucket rate limiter** and `SET NX EX` **idempotency middleware**, eliminating **100% of duplicate deliveries** under a **5,000-request / 100-VU** concurrent retry storm (4,500 duplicates blocked; exactly 500 unique rows persisted in PostgreSQL).
> - Implemented **exponential backoff with jitter** (`2s → 32s`), **RabbitMQ Dead-Letter Queue (DLQ)** routing, and a `/replay` recovery endpoint, achieving **100% eventual delivery** under simulated **20% downstream outages**.
> - Packaged services with multi-stage **distroless** Docker builds reducing container footprint by **up to 96.8%** (**26.1 MB** worker / **28.5 MB** gRPC service), deployed on **Kubernetes** with **HPA** autoscaling (2–10 pods) and **Prometheus** `/metrics` observability.

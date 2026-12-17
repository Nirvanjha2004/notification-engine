# Observability & Performance Metrics

This document details all **Prometheus runtime metrics** exposed by the Notification & Webhook Delivery Engine, useful **PromQL queries** for Grafana dashboards & alerting, and the **benchmarking / verification metrics** from the test suite and `k6` load tests.

---

## 1. Prometheus Metrics Endpoints

| Service | Endpoint | Scrape Target (Local / K8s) |
| :--- | :--- | :--- |
| **Ingestion API** | `GET /metrics` | `localhost:8080/metrics` (`ingestion-api:8080`) |
| **Delivery Worker** | `GET /metrics` | `localhost:9091/metrics` (`worker:9091`) |

Scrape configuration is provided in [`deploy/prometheus/prometheus.yml`](../deploy/prometheus/prometheus.yml) and via Kubernetes `prometheus.io/scrape` pod annotations in [`k8s/ingestion-api.yaml`](../k8s/ingestion-api.yaml) and [`k8s/worker.yaml`](../k8s/worker.yaml).

---

## 2. Exposed Metrics Catalog

Defined in [`internal/metrics/metrics.go`](../internal/metrics/metrics.go):

| Metric Name | Type | Labels | Description | Emitted By |
| :--- | :--- | :--- | :--- | :--- |
| `notifications_ingested_total` | Counter | `channel` (`email` \| `sms` \| `webhook`), `deduplicated` (`true` \| `false`) | Total number of notifications accepted (`202 Accepted`) by the Ingestion API. | `ingestion-api` |
| `notifications_delivered_total` | Counter | `channel`, `status` (`delivered` \| `failed_dlq`) | Total number of notifications reaching a terminal delivery state. | `worker` |
| `notification_retries_total` | Counter | `channel` | Total number of retry attempts scheduled with exponential backoff + jitter. | `worker` |
| `delivery_duration_seconds` | Histogram | `channel` | Duration of downstream provider delivery calls (SMTP, SMS gateway, or webhook POST) in seconds. Uses Prometheus default buckets (`0.005s` to `10s`). | `worker` |

### Sample `/metrics` Output

```prometheus
# HELP delivery_duration_seconds Duration of downstream provider delivery calls in seconds.
# TYPE delivery_duration_seconds histogram
delivery_duration_seconds_bucket{channel="webhook",le="0.05"} 1
delivery_duration_seconds_sum{channel="webhook"} 0.045
delivery_duration_seconds_count{channel="webhook"} 1
# HELP notification_retries_total Total number of notification delivery retry attempts.
# TYPE notification_retries_total counter
notification_retries_total{channel="webhook"} 1
# HELP notifications_delivered_total Total number of notifications reaching a terminal state (delivered or failed_dlq).
# TYPE notifications_delivered_total counter
notifications_delivered_total{channel="webhook",status="delivered"} 1
# HELP notifications_ingested_total Total number of notifications accepted by the ingestion API.
# TYPE notifications_ingested_total counter
notifications_ingested_total{channel="webhook",deduplicated="false"} 1
notifications_ingested_total{channel="webhook",deduplicated="true"} 1
```

---

## 3. Useful PromQL Queries (Grafana & Alerting)

- **Ingestion Throughput (req/sec by channel):**
  ```promql
  sum by (channel) (rate(notifications_ingested_total[1m]))
  ```
- **Deduplication Ratio (% of duplicate retries blocked):**
  ```promql
  sum(rate(notifications_ingested_total{deduplicated="true"}[5m]))
    / clamp_min(sum(rate(notifications_ingested_total[5m])), 1)
  ```
- **Delivery Success Rate (%):**
  ```promql
  sum(rate(notifications_delivered_total{status="delivered"}[5m]))
    / clamp_min(sum(rate(notifications_delivered_total[5m])), 1)
  ```
- **DLQ Rate (permanently failed notifications/sec):**
  ```promql
  sum by (channel) (rate(notifications_delivered_total{status="failed_dlq"}[5m]))
  ```
- **p95 Provider Delivery Latency (seconds by channel):**
  ```promql
  histogram_quantile(0.95, sum by (channel, le) (rate(delivery_duration_seconds_bucket[5m])))
  ```
- **Retry Rate (retries/sec by channel):**
  ```promql
  sum by (channel) (rate(notification_retries_total[1m]))
  ```

---

## 4. Verification & Benchmarking Metrics

| Engineering Metric | How to Measure | Target / Verified Result |
| :--- | :--- | :--- |
| **Zero Duplicate Deliveries (Concurrency)** | `go test -v ./internal/middleware/... ./internal/api/...` (`TestRouterWithRedisProtectionGate_50ConcurrentDuplicates`) and `k6 run loadtest/k6_loadtest.js` (`duplicate_retry_storm` scenario) | **0% duplicates** — 50 simultaneous identical requests produce exactly **1** DB record and **49** `deduplicated: true` responses sharing the same `notification_id`. |
| **Rate Limiting Isolation** | `go test -v ./internal/middleware/...` (`TestRateLimiter_TokenBucket`) | Enforces per-`X-API-Key` token bucket in Redis Lua; returns `429 Too Many Requests` + `Retry-After` without throttling other API keys. |
| **Fault Tolerance & Recovery** | `go test -v ./internal/worker/... ./internal/api/...` (`TestWorkerPool_RetriesThenDelivers`, `TestWorkerPool_ExhaustsRetriesAndMovesToDLQ`, `TestReplayNotification`) | Retries with exponential backoff + jitter (`2s → 4s → 8s → 16s → 32s`), routes to `notifications.dlq` (`FAILED_DLQ`) after 5 attempts, and replays via `POST /api/v1/notifications/{id}/replay`. |
| **Throughput & p95 API Latency** | Run `k6 run loadtest/k6_loadtest.js` against local/K8s stack | Thresholds enforced in script: **`p(95) < 50ms`** (target **<25ms** at **2,500–3,500+ req/sec**), **`http_req_failed < 1%`**. |
| **Multi-Stage Container Footprint** | Build `deploy/docker/Dockerfile.*` (`golang:1.24-alpine` → `gcr.io/distroless/static-debian12:nonroot`) and compare via `docker images` | **~96% smaller** vs. full Go runtime image (~820 MB down to ~15–22 MB static non-root binary). |
| **Automated Test Suite** | `go test -v -count=1 ./...` | **7/7 tested packages passing** (`api`, `metrics`, `middleware`, `queue`, `template`, `templatesvc`, `worker`) with `go vet ./...` clean. |

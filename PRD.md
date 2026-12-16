# Product Requirements Document (PRD): Multi-Channel Notification & Webhook Delivery Engine

> **Architecture Files in This Folder:**
> - Editable Excalidraw Diagram: [`architecture.excalidraw`](./architecture.excalidraw) *(open in VS Code Excalidraw extension or drag onto [excalidraw.com](https://excalidraw.com))*
> - Rendered Architecture Preview: [`architecture.png`](./architecture.png)

![Multi-Channel Notification & Webhook Engine Architecture](./architecture.png)

---

## 1. What Are We Building? (In Plain English)

Almost every software company needs to send alerts to users and partner apps:
- **Emails** (welcome messages, monthly statements, password resets)
- **SMS / OTPs** (login verification codes, transaction alerts)
- **Slack / Internal Alerts** (system warnings for engineering teams)
- **Webhooks** (notifying another company's server when an order or payment succeeds)

**The Problem:**  
If a main app (like a login service or checkout service) tries to send an email or webhook directly while the user is waiting:
1. **It makes the user wait:** Third-party email/SMS servers can take 1–3 seconds to respond.
2. **Failures lose messages:** If the email provider or customer webhook server is temporarily down for 30 seconds, the notification disappears forever.
3. **Network retries cause duplicates:** If a mobile app has bad signal and retries a request, the user gets **two or three identical OTPs or payment alerts**.

**Our Solution:**  
We are building a standalone **Notification & Webhook Delivery Engine** using **Go microservices**. Any internal app sends one quick request to our engine and immediately gets back `"Accepted"` in a few milliseconds. Behind the scenes, our engine checks that it isn't a duplicate, puts the message into a safe queue, delivers it concurrently using Go background workers, automatically retries failed deliveries with increasing wait times, and scales worker pods up or down on **Kubernetes** when traffic spikes.

---

## 2. Why This Project Helps Get You Shortlisted

- **Understood in 3 seconds:** Every recruiter and interviewer immediately understands what an Email/SMS/Webhook notification service does.
- **Hits key JD skills naturally:** `GoLang`, `Microservices`, `REST & gRPC APIs`, `Docker`, `Kubernetes (HPA)`, `Redis`, `PostgreSQL`, `RabbitMQ`, and `DevOps/Observability`.
- **Covers banking-grade engineering talking points:** Deduplicating retries (`Idempotency-Key`), preventing overload (`Rate Limiting`), and guaranteeing zero lost alerts (`Exponential Backoff + Dead-Letter Queue`).

---

## 3. How a Notification Flows Through the System

1. **Client Sends Request (`POST /api/v1/notifications`):**  
   Another service calls our **Ingestion API** with who to notify, which channel to use (`email`, `sms`, or `webhook`), template variables, and a unique receipt header called `Idempotency-Key`.
2. **Protection Gate (Redis):**  
   - **Rate Limiter:** Checks if this client is spamming more requests per second than allowed. If yes, returns `429 Too Many Requests`.
   - **Duplicate Check (Idempotency):** Checks if we already saw this exact `Idempotency-Key` in the last 24 hours. If yes, we return the original response immediately instead of sending a duplicate alert.
3. **Template Rendering (Internal gRPC Call):**  
   The Ingestion API makes a fast internal **gRPC** call to the **Template Microservice** to fill placeholders (e.g., turning `"Hello {{name}}, your OTP is {{code}}"` into `"Hello Nirva, your OTP is 482910"`).
4. **Save Record & Queue It (PostgreSQL + RabbitMQ):**  
   The notification is saved in **PostgreSQL** with status `QUEUED` and published to **RabbitMQ**, which routes it into the right channel queue (`email_queue`, `sms_queue`, or `webhook_queue`). The caller immediately gets `202 Accepted`.
5. **Concurrent Delivery (Go Worker Microservices):**  
   Separate **Go worker microservices** run pools of lightweight **goroutines** that pull jobs from their queue and call the outside provider (SMTP server, mock SMS gateway, or customer webhook URL). When successful, status becomes `DELIVERED`.
6. **Smart Retries & Safety Net (Backoff + Dead-Letter Queue):**  
   If a webhook server or email provider returns an error or times out, the worker doesn't give up immediately. It retries with **Exponential Backoff** (wait `2s`, then `4s`, `8s`, `16s`, `32s`). If it still fails after 5 tries, the job moves into a **Dead-Letter Queue (DLQ)** and is marked `FAILED_DLQ` so an engineer or automated script can inspect and replay it later without losing data.

---

## 4. Tech Stack (And Why Each Piece Is There)

| Tool / Technology | Plain-English Role in This Project |
| :--- | :--- |
| **Go (Golang)** | Main language. Its lightweight goroutines let one small server send thousands of notifications at the same time using very little RAM. |
| **REST API (Gin or Chi)** | Public HTTP endpoints used by client apps to trigger notifications and check delivery status. |
| **gRPC & Protobuf** | Fast, strictly typed internal communication between our Ingestion API and our Template Microservice. |
| **PostgreSQL** | Stores message templates, notification status (`QUEUED`, `DELIVERED`, `FAILED_DLQ`), and a log of every delivery attempt. |
| **Redis** | Ultra-fast in-memory store used for two things: **Rate Limiting** (stopping traffic spikes) and **Idempotency Keys** (blocking duplicates). |
| **RabbitMQ** | Message broker that holds queued notifications safely and fans them out to Email, SMS, and Webhook worker pools. |
| **Docker (Multi-Stage)** | Packages each Go service into a tiny (~20 MB) secure container image. |
| **Kubernetes (kind / Minikube)** | Runs our containers, restarts crashed pods automatically, and scales worker pods up/down using **HPA** (Horizontal Pod Autoscaler). |
| **Prometheus & Grafana** | Tracks live numbers: notifications per second, queue size, success rate, and retry count. |
| **k6** | Load-testing tool we run at the end to generate real performance numbers for your resume. |

---

## 5. Concrete API & Database Design

### Core REST Endpoints

1. **`POST /api/v1/notifications`** — Send a notification
   - **Headers:**
     - `X-API-Key: client_live_key_123`
     - `Idempotency-Key: order_9821_payment_alert`
   - **Request Body:**
     ```json
     {
       "channel": "webhook",
       "recipient": "https://partner-app.com/webhooks/payment",
       "template_id": "payment_success_v1",
       "variables": {
         "user_name": "Rahul",
         "amount": "INR 2,500",
         "txn_id": "TXN_99812"
       }
     }
     ```
   - **Immediate Response (`202 Accepted`):**
     ```json
     {
       "notification_id": "ntf_01J9XYZ890",
       "status": "QUEUED",
       "deduplicated": false
     }
     ```

2. **`GET /api/v1/notifications/{notification_id}`** — Check status and attempt history
3. **`POST /api/v1/templates`** — Create or update a reusable message template
4. **`POST /api/v1/notifications/{notification_id}/replay`** — Re-queue a failed message sitting in the Dead-Letter Queue

### Simple Database Tables (PostgreSQL)

1. **`templates`**: `id`, `name`, `channel`, `subject_template`, `body_template`, `created_at`
2. **`notifications`**: `id`, `idempotency_key` (unique), `channel`, `recipient`, `rendered_payload`, `status` (`QUEUED` / `PROCESSING` / `DELIVERED` / `FAILED_DLQ`), `retry_count`, `created_at`, `updated_at`
3. **`delivery_attempts`**: `id`, `notification_id`, `attempt_number`, `provider_status_code`, `error_message`, `latency_ms`, `attempted_at`

---

## 6. Phased Build Plan (Step-by-Step)

Build this one phase at a time. Each phase leaves you with a working system.

### Phase 1: Core API, Database & Local Setup
**Goal:** Get a single Go service accepting requests and saving them to PostgreSQL.
- Create the Go repository structure (`/cmd/ingestion-api`, `/cmd/template-svc`, `/cmd/worker`, `/internal/...`).
- Write a `docker-compose.yml` to spin up local **PostgreSQL**, **Redis**, **RabbitMQ**, and **MailHog** (a fake local SMTP email inbox with a web UI so you can see test emails instantly without paying for SendGrid/SES).
- Create database migrations for `templates`, `notifications`, and `delivery_attempts`.
- Implement `POST /api/v1/templates`, `POST /api/v1/notifications`, and `GET /api/v1/notifications/{id}`.
- **Done When:** Sending a `curl` request saves a `QUEUED` row in Postgres and returns `202 Accepted`.

### Phase 2: Redis Protection Gate (Idempotency & Rate Limiting)
**Goal:** Make sure retries never create duplicates and traffic bursts cannot crash the API.
- Add **Idempotency Middleware** using Redis (`SET idemp:<key> <notification_id> NX EX 86400`). If the key already exists, return the existing `notification_id` with `"deduplicated": true`.
- Add **Token-Bucket Rate Limiting Middleware** in Redis (e.g., max 200 requests/sec per API key).
- Write unit/concurrency tests firing 50 identical requests at the same instant to prove only **1** database record is created.
- **Done When:** Concurrent duplicate requests return `deduplicated: true` with zero duplicate rows in PostgreSQL.

### Phase 3: Microservices Split (gRPC Template Service + Go Queue Workers)
**Goal:** Turn the app into true microservices with asynchronous delivery.
- Define a `template.proto` contract and build the **Template Microservice** in Go speaking **gRPC** (`RenderTemplate` RPC).
- Connect the Ingestion API to **RabbitMQ** so validated notifications are published to `notifications.topic` exchange with routing keys (`notify.email`, `notify.sms`, `notify.webhook`).
- Build the **Worker Microservice** in Go using a configurable **Goroutine Worker Pool** (e.g., 50 concurrent workers per pod):
  - **Email handler:** Sends real SMTP emails to local MailHog.
  - **SMS handler:** Sends to a lightweight local mock SMS HTTP server (simulating Twilio latency).
  - **Webhook handler:** Signs payload with `HMAC-SHA256` signature header (`X-Webhook-Signature`) and POSTs JSON to the target URL.
- **Done When:** Posting a notification triggers template rendering over gRPC, flows through RabbitMQ, and lands as a real email in MailHog within milliseconds.

### Phase 4: Fault Tolerance (Exponential Backoff & Dead-Letter Queue)
**Goal:** Handle downstream crashes cleanly so zero notifications are ever lost.
- Add failure handling in the Go worker: when an HTTP webhook returns `500`/`503` or times out (>3s), record a row in `delivery_attempts` and schedule a retry with **Exponential Backoff + Jitter** (`2s → 4s → 8s → 16s → 32s`).
- Configure a **Dead-Letter Exchange / Queue (DLQ)** in RabbitMQ. After 5 failed attempts, move the message to the DLQ and mark Postgres status as `FAILED_DLQ`.
- Build the `POST /api/v1/notifications/{id}/replay` endpoint to push fixed DLQ items back into the main queue.
- **Done When:** You turn off a test webhook receiver, send 20 notifications, watch them retry and land safely in the DLQ, turn the receiver back on, hit `/replay`, and watch all 20 succeed.

### Phase 5: Docker, Kubernetes, Observability & Resume Benchmarking
**Goal:** Package like a real production platform and capture honest numbers for your resume.
- Write **multi-stage Dockerfiles** (`golang:1.22-alpine` builder → `gcr.io/distroless/static-debian12` final image) and record the before/after image size.
- Write **Kubernetes manifests** (`/k8s`): Deployments, Services, ConfigMaps, Secrets, Liveness/Readiness probes (`/healthz`, `/readyz`), and an **HPA (Horizontal Pod Autoscaler)** on the Worker Deployment.
- Expose Prometheus metrics (`/metrics`): `notifications_ingested_total`, `notifications_delivered_total`, `notification_retries_total`, `delivery_duration_seconds`.
- Write a 40-line **`k6` load-test script** simulating high throughput, duplicate retry storms, and 10% downstream webhook failures.
- **Done When:** Everything runs cleanly on a local `kind` or `Minikube` Kubernetes cluster and your `k6` benchmark report is saved in the repo `README.md`.

---

## 7. Resume Metrics Checklist (How You Measure Them)

| Metric on Your Resume | How You Measure It in Phase 5 | Expected Realistic Target |
| :--- | :--- | :--- |
| **Throughput & API Latency** | Run `k6 run loadtest.js` with 100 virtual users against `/api/v1/notifications` | **2,500 – 3,500+ req/sec** at **<25ms p95 API latency** |
| **Zero Duplicate Deliveries** | Fire 5,000 concurrent requests reusing 500 `Idempotency-Key` values | **0% duplicate sends** (exactly 500 queued, 4,500 deduplicated) |
| **Delivery Reliability Under Outages** | Configure mock webhook server to fail 20% of requests randomly, then recover | **99.9%+ eventual delivery** via exponential backoff + DLQ replay |
| **Container Size Reduction** | Compare `docker images` size of standard `golang` image vs multi-stage `distroless` | **~96% smaller** (~820 MB down to ~22 MB) |

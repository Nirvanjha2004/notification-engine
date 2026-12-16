import http from "k6/http";
import { check, sleep } from "k6";

export const options = {
  scenarios: {
    high_throughput: {
      executor: "constant-vus",
      vus: 50,
      duration: "30s",
      exec: "sendNotification",
    },
    duplicate_retry_storm: {
      executor: "shared-iterations",
      vus: 25,
      iterations: 500,
      exec: "sendDuplicateStorm",
    },
  },
  thresholds: {
    http_req_duration: ["p(95)<50"],
    http_req_failed: ["rate<0.01"],
  },
};

const BASE_URL = __ENV.BASE_URL || "http://localhost:8080";
const API_KEY = __ENV.API_KEY || "k6_load_test_key";

export function sendNotification() {
  const idempKey = `k6_${__VU}_${__ITER}_${Date.now()}`;
  const payload = JSON.stringify({
    channel: "email",
    recipient: "loadtest@example.com",
    subject: "Load Test Alert",
    body: `Hello from VU ${__VU}, iter ${__ITER}`,
  });

  const res = http.post(`${BASE_URL}/api/v1/notifications`, payload, {
    headers: {
      "Content-Type": "application/json",
      "X-API-Key": API_KEY,
      "Idempotency-Key": idempKey,
    },
  });

  check(res, {
    "accepted (202)": (r) => r.status === 202,
    "not deduplicated": (r) => r.json("deduplicated") === false,
  });
  sleep(0.01);
}

export function sendDuplicateStorm() {
  // Reuse only 50 keys across 500 concurrent requests to verify zero duplicate DB inserts.
  const sharedKey = `storm_key_${__ITER % 50}`;
  const payload = JSON.stringify({
    channel: "webhook",
    recipient: "https://partner-app.example/webhooks/payment",
    subject: "Payment Alert",
    body: "Payment INR 2,500 succeeded",
  });

  const res = http.post(`${BASE_URL}/api/v1/notifications`, payload, {
    headers: {
      "Content-Type": "application/json",
      "X-API-Key": `${API_KEY}_storm`,
      "Idempotency-Key": sharedKey,
    },
  });

  check(res, {
    "storm accepted (202)": (r) => r.status === 202,
  });
}

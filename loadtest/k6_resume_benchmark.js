import http from "k6/http";
import { check } from "k6";
import exec from "k6/execution";
import { Counter, Trend } from "k6/metrics";

const stormFresh = new Counter("storm_fresh_total");
const stormDedup = new Counter("storm_deduplicated_total");
const throughputLatency = new Trend("throughput_latency_ms", true);

export const options = {
  scenarios: {
    duplicate_retry_storm: {
      executor: "shared-iterations",
      vus: 100,
      iterations: 5000,
      exec: "sendDuplicateStorm",
      startTime: "0s",
    },
    throughput_benchmark: {
      executor: "constant-vus",
      vus: 100,
      duration: "15s",
      exec: "sendThroughput",
      startTime: "4s",
    },
  },
};

const BASE_URL = __ENV.BASE_URL || "http://localhost:8080";

export function sendDuplicateStorm() {
  // Reuse exactly 500 unique keys across 5,000 concurrent requests.
  const keyIndex = exec.scenario.iterationInTest % 500;
  const sharedKey = `storm500_key_${keyIndex}`;
  const payload = JSON.stringify({
    channel: "email",
    recipient: "storm@example.com",
    subject: "Storm OTP",
    body: "Your OTP is 482910",
  });

  const res = http.post(`${BASE_URL}/api/v1/notifications`, payload, {
    headers: {
      "Content-Type": "application/json",
      "X-API-Key": "bench_storm_key",
      "Idempotency-Key": sharedKey,
    },
  });

  const ok = check(res, { "storm 202": (r) => r.status === 202 });
  if (ok) {
    if (res.json("deduplicated") === true) {
      stormDedup.add(1);
    } else {
      stormFresh.add(1);
    }
  }
}

export function sendThroughput() {
  const key = `tp2_${__VU}_${__ITER}_${Date.now()}`;
  const payload = JSON.stringify({
    channel: "email",
    recipient: "bench@example.com",
    subject: "Benchmark Alert",
    body: "Hello from k6 benchmark",
  });

  const res = http.post(`${BASE_URL}/api/v1/notifications`, payload, {
    headers: {
      "Content-Type": "application/json",
      "X-API-Key": "bench_throughput_key",
      "Idempotency-Key": key,
    },
  });

  throughputLatency.add(res.timings.duration);
  check(res, { "throughput 202": (r) => r.status === 202 });
}

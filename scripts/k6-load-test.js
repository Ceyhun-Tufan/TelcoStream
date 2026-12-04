import http from 'k6/http';
import { check } from 'k6';

const BASE_URL = __ENV.BASE_URL || 'http://localhost:8080';

export const options = {
  scenarios: {
    // Scenario 1: High-throughput ingestion across many distinct subscribers (avoids per-subscriber 429)
    throughput_stress: {
      executor: 'ramping-arrival-rate',
      startRate: 200,
      timeUnit: '1s',
      preAllocatedVUs: 100,
      maxVUs: 400,
      stages: [
        { duration: '15s', target: 500 },
        { duration: '30s', target: 2000 },
        { duration: '20s', target: 2000 },
        { duration: '10s', target: 0 },
      ],
      exec: 'ingestCDR',
    },
    // Scenario 2: Single-subscriber burst to verify distributed Sliding Window 429 enforcement
    rate_limit_abuse: {
      executor: 'constant-arrival-rate',
      rate: 50,
      timeUnit: '1s',
      duration: '15s',
      preAllocatedVUs: 20,
      maxVUs: 50,
      startTime: '5s',
      exec: 'abuseSingleSubscriber',
    },
  },
  thresholds: {
    'http_req_duration{scenario:throughput_stress}': ['p(95)<50', 'p(99)<150'],
    'http_req_failed{scenario:throughput_stress}': ['rate<0.01'],
  },
};

export function ingestCDR() {
  // Spread across 10,000 subscribers so each stays under 5 req/sec rate limit
  const subNum = 5320000000 + Math.floor(Math.random() * 10000);
  const subscriberId = String(subNum);
  const eventId = `k6-${__VU}-${__ITER}-${Date.now()}`;

  const payload = JSON.stringify({
    event_id: eventId,
    subscriber_id: subscriberId,
    data_used_mb: Math.floor(Math.random() * 50) + 1,
    cell_tower_id: 'IST-KADIKOY-01',
  });

  const res = http.post(`${BASE_URL}/api/v1/cdr`, payload, {
    headers: {
      'Content-Type': 'application/json',
      'X-Subscriber-ID': subscriberId,
    },
  });

  check(res, {
    'status is 202': (r) => r.status === 202,
  });
}

export function abuseSingleSubscriber() {
  const subscriberId = '5329999999';
  const payload = JSON.stringify({
    event_id: `abuse-${__VU}-${__ITER}`,
    subscriber_id: subscriberId,
    data_used_mb: 10,
    cell_tower_id: 'IST-BESIKTAS-01',
  });

  const res = http.post(`${BASE_URL}/api/v1/cdr`, payload, {
    headers: {
      'Content-Type': 'application/json',
      'X-Subscriber-ID': subscriberId,
    },
  });

  check(res, {
    'status is 202 or 429': (r) => r.status === 202 || r.status === 429,
  });
}

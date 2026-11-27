import http from 'k6/http';
import { check } from 'k6';

const baseURL = __ENV.BASE_URL || 'http://localhost:8080';

export const options = {
  scenarios: {
    decisions: {
      executor: 'constant-arrival-rate',
      rate: Number(__ENV.RATE || 1000),
      timeUnit: '1s',
      duration: __ENV.DURATION || '30s',
      preAllocatedVUs: 50,
      maxVUs: 500,
    },
  },
  thresholds: {
    http_req_duration: ['p(99)<5'],
    http_req_failed: ['rate<0.01'],
  },
};

let sequence = 0;

export default function () {
  sequence += 1;
  const response = http.post(
    `${baseURL}/v1/check`,
    JSON.stringify({ client_id: `load-${__VU}-${sequence}`, endpoint: '/api/v1/load', cost: 1 }),
    { headers: { 'Content-Type': 'application/json' } },
  );
  check(response, {
    'decision returned': (r) => r.status === 200 || r.status === 429,
    'decision JSON valid': (r) => {
      try { return typeof JSON.parse(r.body).allowed === 'boolean'; } catch (_) { return false; }
    },
  });
}

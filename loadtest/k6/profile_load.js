import http from 'k6/http';
import { check } from 'k6';

// Lightweight constant-load profile driver for pprof capture ONLY.
// NOT a performance benchmark; see Module 17 for full k6 load/chaos scenarios.
export const options = {
  scenarios: {
    constant_rps: {
      executor: 'constant-arrival-rate',
      rate: Number(__ENV.PROFILE_RPS || 500),
      timeUnit: '1s',
      duration: __ENV.PROFILE_DURATION || '35s',
      preAllocatedVUs: 32,
      maxVUs: 128,
    },
  },
};

const targetURL = __ENV.TARGET_URL || 'http://127.0.0.1:8080/api/items';
const apiKey = __ENV.API_KEY || '';

export default function () {
  const params = apiKey ? { headers: { 'X-API-Key': apiKey } } : {};
  const res = http.get(targetURL, params);
  check(res, {
    'status is 200': (r) => r.status === 200,
  });
}

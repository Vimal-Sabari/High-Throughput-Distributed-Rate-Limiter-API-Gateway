import { check } from 'k6';
import http from 'k6/http';
import {
  SUMMARY_TREND_STATS,
  buildLoadPath,
  buildTargets,
  envFloat,
  envInt,
  envStr,
  isSmoke,
  sizeVUs,
} from '../lib/config.js';
import { buildRequestHeaders, pickTarget } from '../lib/clients.js';
import { configureExpectedStatuses, recordResponse } from '../lib/checks.js';

// S2 Quota enforcement correctness check under offered load > configured policy rate.
// NO warm-up scenario: evaluated over the WHOLE run from request 1 (bucket starts full)
// against internal/quotacheck analytical upper/lower bounds.
const smoke = isSmoke();
const algo = envStr('ALGO', 'tb'); // tb | swl
const rate = smoke ? envInt('SMOKE_RATE', 60) : envInt('RATE', 400);
const duration = smoke ? envStr('SMOKE_MEASURE', '10s') : envStr('MEASURE_DURATION', '20s');
const expectedP99Sec = envFloat('EXPECTED_P99_SEC', 0.05);
const targets = buildTargets();
const targetPath = buildLoadPath();
const vus = sizeVUs(rate, expectedP99Sec);

export const options = {
  discardResponseBodies: false,
  summaryTrendStats: SUMMARY_TREND_STATS,
  scenarios: {
    measure: {
      executor: 'constant-arrival-rate',
      rate,
      timeUnit: '1s',
      duration,
      preAllocatedVUs: vus.preAllocatedVUs,
      maxVUs: vus.maxVUs,
      gracefulStop: '2s',
      tags: { phase: 'measure' },
    },
  },
  thresholds: {
    'http_req_duration{phase:measure}': ['p(99)<60000'],
    'http_reqs{phase:measure}': ['count>=0'],
    'http_req_failed{phase:measure}': ['rate==0'],
    'dropped_iterations{scenario:measure}': ['count==0'],
    'lt_status_429': ['count>0'],
  },
};

let cbInit = false;

export default function () {
  if (!cbInit) {
    // 429 is policy enforcement, NOT an error (Rule 8).
    configureExpectedStatuses(true, false);
    cbInit = true;
  }
  const clientMode = algo === 'swl' ? 'hotkey_swl' : 'hotkey_tb';
  const url = `${pickTarget(targets)}${targetPath}`;
  const res = http.get(url, { headers: buildRequestHeaders(clientMode) });
  check(res, {
    'status is 200 or 429': (r) => r.status === 200 || r.status === 429,
  });
  recordResponse(res, { wholeRun: true });
}

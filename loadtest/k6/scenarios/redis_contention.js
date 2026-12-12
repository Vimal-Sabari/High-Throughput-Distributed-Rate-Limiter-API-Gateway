import { check } from 'k6';
import http from 'k6/http';
import {
  SUMMARY_TREND_STATS,
  buildLoadPath,
  buildTargets,
  envFloat,
  envStr,
  measureDuration,
  resolveRate,
  warmupDuration,
  warmupMeasureScenarios,
} from '../lib/config.js';
import { buildRequestHeaders, pickTarget } from '../lib/clients.js';
import { configureExpectedStatuses, recordResponse } from '../lib/checks.js';
import { buildBaseThresholds } from '../lib/summary.js';

// S6 Redis Contention:
// - CLIENT_MODE=unlim_key (6a: single hot key)
// - CLIENT_MODE=many_ips (6b: 10,000 distinct IPs via X-Forwarded-For + loadtest CIDR trust)
// - CLIENT_MODE=skewed_1pct (6c: 1% single hot IP, 99% across 10,000 IPs)
// TARGET_PATH=/load (token bucket) or /load/swl (sliding window).
const clientMode = envStr('CLIENT_MODE', 'unlim_key');
const rate = resolveRate('RATE', 'r_50', 500);
const warmupDur = warmupDuration('20s');
const measureDur = measureDuration('30s');
const expectedP99Sec = envFloat('EXPECTED_P99_SEC', 0.05);
const targets = buildTargets();
const targetPath = buildLoadPath();

export const options = {
  discardResponseBodies: false,
  summaryTrendStats: SUMMARY_TREND_STATS,
  scenarios: warmupMeasureScenarios({
    rate,
    warmupRate: rate,
    warmupDur,
    measureDur,
    expectedP99Sec,
  }),
  thresholds: {
    ...buildBaseThresholds({ requireZeroDrops: true, enforceExpectedOK: true, allowFailures: false }),
    'lt_status_429': ['count==0'], // S6 uses non-binding limits to isolate Redis contention
  },
};

let cbInit = false;

export default function () {
  if (!cbInit) {
    configureExpectedStatuses(false, false);
    cbInit = true;
  }
  const url = `${pickTarget(targets)}${targetPath}`;
  const res = http.get(url, { headers: buildRequestHeaders(clientMode) });
  check(res, { 'status is 200': (r) => r.status === 200 });
  recordResponse(res);
}

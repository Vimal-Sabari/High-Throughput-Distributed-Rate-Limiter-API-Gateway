import { check } from 'k6';
import http from 'k6/http';
import {
  SUMMARY_TREND_STATS,
  buildLoadPath,
  buildTargets,
  envFloat,
  measureDuration,
  resolveRate,
  warmupDuration,
  warmupMeasureScenarios,
} from '../lib/config.js';
import { buildRequestHeaders, pickTarget } from '../lib/clients.js';
import { configureExpectedStatuses, recordResponse } from '../lib/checks.js';
import { buildBaseThresholds } from '../lib/summary.js';

// S1 Overhead A/B (DIRECT V0 and GATEWAY V1..V5 at 25/50/75% R_sat, 0ms or 10ms backend delay).
// Non-binding policies are verified non-binding via lt_status_429 == 0 threshold.
const rateKey = __ENV.RATE_KEY || 'r_50';
const rate = resolveRate('RATE', rateKey, 500);
const warmupDur = warmupDuration('20s');
const measureDur = measureDuration('30s');
const expectedP99Sec = envFloat('EXPECTED_P99_SEC', 0.05);
const targets = buildTargets();
const targetPath = buildLoadPath();

const thresholds = {
  ...buildBaseThresholds({ requireZeroDrops: true, enforceExpectedOK: true, allowFailures: false }),
  'lt_status_429': ['count==0'], // verifies policy remained strictly non-binding
};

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
  thresholds,
};

let cbInit = false;

export default function () {
  if (!cbInit) {
    configureExpectedStatuses(false, false);
    cbInit = true;
  }
  const url = `${pickTarget(targets)}${targetPath}`;
  const res = http.get(url, { headers: buildRequestHeaders('none') });
  check(res, { 'status is 200': (r) => r.status === 200 });
  recordResponse(res);
}

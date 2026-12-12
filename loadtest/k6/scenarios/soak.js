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

// S5 Soak scenario: default 30m at 50% R_sat (configurable SOAK_DURATION) alongside admin
// pprof goroutine/heap sampling & docker stats resource sampling every 10s.
const rate = resolveRate('RATE', 'r_50', 500);
const warmupDur = warmupDuration('20s');
const measureDur = measureDuration('30m');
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
  thresholds: buildBaseThresholds({
    requireZeroDrops: true,
    enforceExpectedOK: true,
    allowFailures: false,
  }),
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

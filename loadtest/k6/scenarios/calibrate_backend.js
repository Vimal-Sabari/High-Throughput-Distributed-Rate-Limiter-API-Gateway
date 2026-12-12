import { check } from 'k6';
import http from 'k6/http';
import {
  SUMMARY_TREND_STATS,
  buildLoadPath,
  buildTargets,
  envInt,
  envStr,
  isSmoke,
  sizeVUs,
} from '../lib/config.js';
import { pickTarget } from '../lib/clients.js';
import { configureExpectedStatuses, recordResponse } from '../lib/checks.js';

// S0a/S0b Calibration Probe for direct backend & k6 generator ceiling.
// CALIBRATION_MODE=closed uses ramping-vus (explicitly labeled CLOSED-LOOP CAPACITY PROBE
// per Rule 1; closed loops omit coordinated tail latency and are used strictly for Stage 2 probes).
// CALIBRATION_MODE=open uses ramping-arrival-rate (open model) with per-stage sub-metrics.

const mode = envStr('CALIBRATION_MODE', 'open'); // closed | open
const smoke = isSmoke();
const targetPath = buildLoadPath();
const targets = buildTargets();

const stagesList = smoke
  ? [
      { label: 's1', target: mode === 'closed' ? 10 : 50, duration: '4s' },
      { label: 's2', target: mode === 'closed' ? 20 : 100, duration: '4s' },
    ]
  : mode === 'closed'
    ? [
        { label: 'vu_16', target: 16, duration: '15s' },
        { label: 'vu_64', target: 64, duration: '15s' },
        { label: 'vu_128', target: 128, duration: '15s' },
        { label: 'vu_256', target: 256, duration: '15s' },
      ]
    : [
        { label: 'r_500', target: envInt('CAL_S1', 500), duration: '20s' },
        { label: 'r_1500', target: envInt('CAL_S2', 1500), duration: '20s' },
        { label: 'r_3000', target: envInt('CAL_S3', 3000), duration: '20s' },
        { label: 'r_5000', target: envInt('CAL_S4', 5000), duration: '20s' },
        { label: 'r_8000', target: envInt('CAL_S5', 8000), duration: '20s' },
        { label: 'r_12000', target: envInt('CAL_S6', 12000), duration: '20s' },
      ];

function parseDurMs(d) {
  const m = /^(\d+)(s|m)$/.exec(d);
  if (!m) return 10000;
  return parseInt(m[1], 10) * (m[2] === 'm' ? 60000 : 1000);
}

const cumulativeEnds = [];
let accMs = 0;
for (const st of stagesList) {
  accMs += parseDurMs(st.duration);
  cumulativeEnds.push({ label: st.label, endMs: accMs });
}

const maxTarget = Math.max(...stagesList.map((s) => s.target));
const vus = sizeVUs(maxTarget, 0.02);

const thresholds = {
  'http_req_duration{phase:measure}': ['p(99)<60000'],
  'http_reqs{phase:measure}': ['count>=0'],
  'http_req_failed{phase:measure}': ['rate>=0'],
  'dropped_iterations{scenario:measure}': ['count>=0'],
};
for (const st of stagesList) {
  thresholds[`http_req_duration{phase:measure,stage:${st.label}}`] = ['p(99)>=0'];
  thresholds[`http_reqs{phase:measure,stage:${st.label}}`] = ['count>=0'];
  thresholds[`http_req_failed{phase:measure,stage:${st.label}}`] = ['rate>=0'];
}

export const options = {
  discardResponseBodies: false,
  summaryTrendStats: SUMMARY_TREND_STATS,
  scenarios: {
    measure:
      mode === 'closed'
        ? {
            executor: 'ramping-vus',
            startVUs: stagesList[0].target,
            stages: stagesList.map((s) => ({ target: s.target, duration: s.duration })),
            gracefulRampDown: '2s',
            tags: { phase: 'measure', loop_model: 'CLOSED_LOOP_CAPACITY_PROBE' },
          }
        : {
            executor: 'ramping-arrival-rate',
            startRate: stagesList[0].target,
            timeUnit: '1s',
            preAllocatedVUs: vus.preAllocatedVUs,
            maxVUs: vus.maxVUs,
            stages: stagesList.map((s) => ({ target: s.target, duration: s.duration })),
            gracefulStop: '5s',
            tags: { phase: 'measure', loop_model: 'open_arrival_calibration' },
          },
  },
  thresholds,
};

let cbInit = false;
let scenarioStartMs = 0;

function currentStageLabel() {
  if (scenarioStartMs === 0) {
    scenarioStartMs = Date.now();
  }
  const elapsed = Date.now() - scenarioStartMs;
  for (const s of cumulativeEnds) {
    if (elapsed < s.endMs) {
      return s.label;
    }
  }
  return cumulativeEnds[cumulativeEnds.length - 1].label;
}

export default function () {
  if (!cbInit) {
    configureExpectedStatuses(false, false);
    cbInit = true;
  }
  const stage = currentStageLabel();
  const url = `${pickTarget(targets)}${targetPath}`;
  const res = http.get(url, { tags: { stage } });
  check(res, { 'status is 200': (r) => r.status === 200 });
  recordResponse(res, { wholeRun: true });
}

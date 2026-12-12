import { check } from 'k6';
import http from 'k6/http';
import {
  SUMMARY_TREND_STATS,
  buildLoadPath,
  buildTargets,
  durationSec,
  envInt,
  isSmoke,
  sizeVUs,
  warmupDuration,
} from '../lib/config.js';
import { buildRequestHeaders, pickTarget } from '../lib/clients.js';
import { configureExpectedStatuses, isMeasurePhase, recordResponse } from '../lib/checks.js';

// S0c Open-model gateway capacity probe (FULL config, ramping-arrival-rate to knee).
const smoke = isSmoke();
const targets = buildTargets();
const targetPath = buildLoadPath();
const warmupDur = warmupDuration('15s');

const stagesList = smoke
  ? [
      { label: 'r_40', target: 40, duration: '4s' },
      { label: 'r_80', target: 80, duration: '4s' },
    ]
  : [
      { label: 'r_250', target: envInt('CAL_S1', 250), duration: '20s' },
      { label: 'r_500', target: envInt('CAL_S2', 500), duration: '20s' },
      { label: 'r_1000', target: envInt('CAL_S3', 1000), duration: '20s' },
      { label: 'r_1500', target: envInt('CAL_S4', 1500), duration: '20s' },
      { label: 'r_2000', target: envInt('CAL_S5', 2000), duration: '20s' },
      { label: 'r_3000', target: envInt('CAL_S6', 3000), duration: '20s' },
      { label: 'r_4000', target: envInt('CAL_S7', 4000), duration: '20s' },
      { label: 'r_6000', target: envInt('CAL_S8', 6000), duration: '20s' },
    ];

const cumulativeEnds = [];
let accMs = 0;
for (const st of stagesList) {
  accMs += Math.round(durationSec(st.duration) * 1000);
  cumulativeEnds.push({ label: st.label, endMs: accMs });
}

const maxTarget = Math.max(...stagesList.map((s) => s.target));
const mVUs = sizeVUs(maxTarget, 0.03);
const wVUs = sizeVUs(stagesList[0].target, 0.03);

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
    warmup: {
      executor: 'constant-arrival-rate',
      rate: stagesList[0].target,
      timeUnit: '1s',
      duration: warmupDur,
      preAllocatedVUs: wVUs.preAllocatedVUs,
      maxVUs: wVUs.maxVUs,
      gracefulStop: '5s',
      tags: { phase: 'warmup' },
    },
    measure: {
      executor: 'ramping-arrival-rate',
      startRate: stagesList[0].target,
      timeUnit: '1s',
      startTime: warmupDur,
      preAllocatedVUs: mVUs.preAllocatedVUs,
      maxVUs: mVUs.maxVUs,
      stages: stagesList.map((s) => ({ target: s.target, duration: s.duration })),
      gracefulStop: '5s',
      tags: { phase: 'measure' },
    },
  },
  thresholds,
};

let cbInit = false;
let measureStartMs = 0;

function currentStageLabel() {
  if (measureStartMs === 0) {
    measureStartMs = Date.now();
  }
  const elapsed = Date.now() - measureStartMs;
  for (const s of cumulativeEnds) {
    if (elapsed < s.endMs) {
      return s.label;
    }
  }
  return cumulativeEnds[cumulativeEnds.length - 1].label;
}

export default function () {
  if (!cbInit) {
    configureExpectedStatuses(true, true);
    cbInit = true;
  }
  const inMeasure = isMeasurePhase('measure');
  const tags = inMeasure ? { stage: currentStageLabel() } : {};
  const url = `${pickTarget(targets)}${targetPath}`;
  const res = http.get(url, { headers: buildRequestHeaders(), tags });
  check(res, { 'status is 200': (r) => r.status === 200 });
  recordResponse(res);
}

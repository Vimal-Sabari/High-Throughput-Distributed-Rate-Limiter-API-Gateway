import { check } from 'k6';
import http from 'k6/http';
import {
  SUMMARY_TREND_STATS,
  buildLoadPath,
  buildTargets,
  durationSec,
  envFloat,
  isSmoke,
  loadRates,
  sizeVUs,
  warmupDuration,
} from '../lib/config.js';
import { buildRequestHeaders, pickTarget } from '../lib/clients.js';
import { configureExpectedStatuses, isMeasurePhase, recordResponse } from '../lib/checks.js';

// S7 Replica Scaling: 1, 2, or 3 gateway replicas (via TARGETS list) driven through fixed
// multiples of R_sat to locate the knee per replica count and detect rig limits cleanly.
const smoke = isSmoke();
const rSat = smoke ? 20 : Math.max(100, Math.round(loadRates().r_sat || 1000));
const warmupDur = warmupDuration('15s');
const stageDur = smoke ? '4s' : '30s';
const multSteps = smoke ? [0.5, 1.0] : [0.5, 1.0, 1.5, 2.0, 2.5, 3.0];

const stagesList = multSteps.map((m) => ({
  label: `mult_${String(m).replace('.', '_')}`,
  target: smoke ? Math.max(10, Math.round(20 * m)) : Math.max(1, Math.round(rSat * m)),
  duration: stageDur,
}));

const stageMs = Math.round(durationSec(stageDur) * 1000);
const maxTarget = Math.max(...stagesList.map((s) => s.target));
const mVUs = sizeVUs(maxTarget, envFloat('EXPECTED_P99_SEC', 0.1));
const wVUs = sizeVUs(stagesList[0].target, 0.05);
const targets = buildTargets();
const targetPath = buildLoadPath();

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

function scaleStage() {
  if (measureStartMs === 0) {
    measureStartMs = Date.now();
  }
  const idx = Math.min(stagesList.length - 1, Math.floor((Date.now() - measureStartMs) / stageMs));
  return stagesList[idx].label;
}

export default function () {
  if (!cbInit) {
    configureExpectedStatuses(true, true);
    cbInit = true;
  }
  const inMeasure = isMeasurePhase('measure');
  const tags = inMeasure ? { stage: scaleStage() } : {};
  const url = `${pickTarget(targets)}${targetPath}`;
  const res = http.get(url, { headers: buildRequestHeaders('none'), tags });
  check(res, { 'status is 200 or 429 or 503': (r) => r.status === 200 || r.status === 429 || r.status === 503 });
  recordResponse(res);
}

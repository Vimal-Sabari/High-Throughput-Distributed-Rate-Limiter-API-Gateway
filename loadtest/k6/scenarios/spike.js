import { check } from 'k6';
import http from 'k6/http';
import {
  SUMMARY_TREND_STATS,
  buildLoadPath,
  buildTargets,
  durationSec,
  envFloat,
  envInt,
  isSmoke,
  loadRates,
  sizeVUs,
  warmupDuration,
} from '../lib/config.js';
import { buildRequestHeaders, pickTarget } from '../lib/clients.js';
import { configureExpectedStatuses, isMeasurePhase, recordResponse } from '../lib/checks.js';

// S4 Spike test: steady 50% R_sat -> instantaneous spike above MAX_IN_FLIGHT for 30s -> recovery.
const smoke = isSmoke();
const rates = smoke ? { r_50: 20, r_sat: 40 } : loadRates();
const baseRate = smoke ? envInt('SMOKE_RATE', 20) : Math.max(50, Math.round(rates.r_50 || 500));
const spikeRate = smoke
  ? envInt('SPIKE_RATE', 80)
  : envInt('SPIKE_RATE', Math.max(baseRate * 4, Math.round((rates.r_sat || 1000) * 2)));
const warmupDur = warmupDuration('20s');

const preDur = smoke ? '4s' : '30s';
const spikeDur = smoke ? '4s' : '30s';
const recDur = smoke ? '4s' : '45s';

const phases = smoke
  ? [
      { label: 'pre_spike', target: baseRate, durMs: durationSec(preDur) * 1000 },
      { label: 'spike', target: spikeRate, durMs: durationSec(spikeDur) * 1000 },
      { label: 'rec_all', target: baseRate, durMs: durationSec(recDur) * 1000 },
    ]
  : [
      { label: 'pre_spike', target: baseRate, durMs: 30000 },
      { label: 'spike', target: spikeRate, durMs: 30000 },
      { label: 'rec_0_15s', target: baseRate, durMs: 15000 },
      { label: 'rec_15_30s', target: baseRate, durMs: 15000 },
      { label: 'rec_30_45s', target: baseRate, durMs: 15000 },
    ];

const cumulativeEnds = [];
let accMs = 0;
for (const p of phases) {
  accMs += p.durMs;
  cumulativeEnds.push({ label: p.label, endMs: accMs });
}

const mVUs = sizeVUs(spikeRate, envFloat('EXPECTED_P99_SEC', 0.1));
const wVUs = sizeVUs(baseRate, 0.05);
const targets = buildTargets();
const targetPath = buildLoadPath();

const thresholds = {
  'http_req_duration{phase:measure}': ['p(99)<60000'],
  'http_reqs{phase:measure}': ['count>=0'],
  'http_req_failed{phase:measure}': ['rate>=0'],
  'dropped_iterations{scenario:measure}': ['count>=0'],
};
for (const p of phases) {
  thresholds[`http_req_duration{phase:measure,stage:${p.label}}`] = ['p(99)>=0'];
  thresholds[`http_reqs{phase:measure,stage:${p.label}}`] = ['count>=0'];
  thresholds[`http_req_failed{phase:measure,stage:${p.label}}`] = ['rate>=0'];
}

export const options = {
  discardResponseBodies: false,
  summaryTrendStats: SUMMARY_TREND_STATS,
  scenarios: {
    warmup: {
      executor: 'constant-arrival-rate',
      rate: baseRate,
      timeUnit: '1s',
      duration: warmupDur,
      preAllocatedVUs: wVUs.preAllocatedVUs,
      maxVUs: wVUs.maxVUs,
      gracefulStop: '3s',
      tags: { phase: 'warmup' },
    },
    measure: {
      executor: 'ramping-arrival-rate',
      startRate: baseRate,
      timeUnit: '1s',
      startTime: warmupDur,
      preAllocatedVUs: mVUs.preAllocatedVUs,
      maxVUs: mVUs.maxVUs,
      stages: [
        { target: baseRate, duration: preDur },
        { target: spikeRate, duration: '1s' },
        { target: spikeRate, duration: spikeDur },
        { target: baseRate, duration: '1s' },
        { target: baseRate, duration: recDur },
      ],
      gracefulStop: '5s',
      tags: { phase: 'measure' },
    },
  },
  thresholds,
};

let cbInit = false;
let measureStartMs = 0;

function spikeStage() {
  if (measureStartMs === 0) {
    measureStartMs = Date.now();
  }
  const elapsed = Date.now() - measureStartMs;
  for (const p of cumulativeEnds) {
    if (elapsed < p.endMs) {
      return p.label;
    }
  }
  return cumulativeEnds[cumulativeEnds.length - 1].label;
}

export default function () {
  if (!cbInit) {
    configureExpectedStatuses(false, true);
    cbInit = true;
  }
  const inMeasure = isMeasurePhase('measure');
  const tags = inMeasure ? { stage: spikeStage() } : {};
  const url = `${pickTarget(targets)}${targetPath}`;
  const res = http.get(url, { headers: buildRequestHeaders('none'), tags });
  check(res, { 'status is 200 or 503': (r) => r.status === 200 || r.status === 503 });
  recordResponse(res);
}

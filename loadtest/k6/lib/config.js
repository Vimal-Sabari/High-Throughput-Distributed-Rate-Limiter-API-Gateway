// Shared loadtest configuration, VU heuristic sizing, and phase helpers for k6 v2.2.0.
// Empirical k6 v2.2.0 notes:
// - summaryTrendStats must explicitly list p(50),p(95),p(99) so summary-export includes them.
// - discardResponseBodies is deliberately kept false identically across DIRECT and GATEWAY arms:
//   k6 v2.2.0 with discardResponseBodies=true still drains full response bytes from the socket,
//   while false preserves res.body so non-2xx responses can parse JSON {"error":"..."} safely.

export const K6_PINNED_VERSION = 'v2.2.0';

export const SUMMARY_TREND_STATS = [
  'min',
  'avg',
  'med',
  'p(50)',
  'p(90)',
  'p(95)',
  'p(99)',
  'max',
];

export function isSmoke() {
  const v = (__ENV.SMOKE || '').toLowerCase();
  return v === '1' || v === 'true' || v === 'yes';
}

export function envInt(name, defVal) {
  const raw = __ENV[name];
  if (raw === undefined || raw === '') {
    return defVal;
  }
  const n = parseInt(raw, 10);
  return Number.isFinite(n) ? n : defVal;
}

export function envFloat(name, defVal) {
  const raw = __ENV[name];
  if (raw === undefined || raw === '') {
    return defVal;
  }
  const n = parseFloat(raw);
  return Number.isFinite(n) ? n : defVal;
}

export function envStr(name, defVal) {
  const raw = __ENV[name];
  return raw !== undefined && raw !== '' ? raw : defVal;
}

// Open-model VU sizing heuristic:
//   VUs >= ceil(rate * expected_p99_seconds * 2)
// Documented in docs/LOADTEST.md (Rule 1).
export function sizeVUs(ratePerSec, expectedP99Sec = 0.05) {
  const r = Math.max(1, ratePerSec);
  const p99 = Math.max(0.005, expectedP99Sec);
  const preAllocated = Math.max(4, Math.ceil(r * p99 * 2));
  const maxVUs = Math.max(preAllocated * 2, preAllocated + 16);
  return { preAllocatedVUs: preAllocated, maxVUs };
}

let cachedRates = null;

export function loadRates() {
  if (cachedRates !== null) {
    return cachedRates;
  }
  let localResolved = '';
  try {
    localResolved = import.meta.resolve('../../rates.json');
  } catch (_) {}

  const candidates = [
    __ENV.RATES_FILE,
    '/loadtest/rates.json',
    localResolved,
  ].filter(Boolean);

  for (const p of candidates) {
    try {
      const txt = open(p);
      if (txt) {
        cachedRates = JSON.parse(txt);
        return cachedRates;
      }
    } catch (_) {
      // Try next candidate path; stage 1 smoke or explicit RATE env may run before rates.json exists.
    }
  }
  cachedRates = {
    r_sat: envInt('R_SAT', 1000),
    r_25: envInt('RATE_25', 250),
    r_50: envInt('RATE_50', 500),
    r_75: envInt('RATE_75', 750),
  };
  return cachedRates;
}

export function resolveRate(envName, rateKey, fallback) {
  if (__ENV[envName] !== undefined && __ENV[envName] !== '') {
    return envInt(envName, fallback);
  }
  if (isSmoke()) {
    return envInt('SMOKE_RATE', 20);
  }
  const rates = loadRates();
  if (rates && typeof rates[rateKey] === 'number' && rates[rateKey] > 0) {
    return Math.round(rates[rateKey]);
  }
  return fallback;
}

export function warmupDuration(defaultDur = '20s') {
  if (isSmoke()) {
    return envStr('SMOKE_WARMUP', '2s');
  }
  return envStr('WARMUP_DURATION', defaultDur);
}

export function measureDuration(defaultDur = '30s') {
  if (isSmoke()) {
    return envStr('SMOKE_MEASURE', '8s');
  }
  return envStr('MEASURE_DURATION', defaultDur);
}

export function durationSec(durStr) {
  const m = /^(\d+(?:\.\d+)?)(ms|s|m|h)$/.exec(String(durStr).trim());
  if (!m) {
    return 0;
  }
  const v = parseFloat(m[1]);
  switch (m[2]) {
    case 'ms':
      return v / 1000;
    case 's':
      return v;
    case 'm':
      return v * 60;
    case 'h':
      return v * 3600;
    default:
      return 0;
  }
}

export function buildTargets() {
  const list = envStr('TARGETS', '');
  if (list) {
    return list
      .split(',')
      .map((s) => s.trim().replace(/\/+$/, ''))
      .filter(Boolean);
  }
  return [envStr('TARGET_URL', 'http://gateway-1:8080').replace(/\/+$/, '')];
}

export function buildLoadPath() {
  const basePath = envStr('TARGET_PATH', '/load');
  const delay = envStr('BACKEND_DELAY', '0s');
  const size = envInt('PAYLOAD_SIZE', 256);
  const sep = basePath.includes('?') ? '&' : '?';
  return `${basePath}${sep}delay=${encodeURIComponent(delay)}&size=${size}`;
}

export function warmupMeasureScenarios({
  rate,
  warmupRate,
  warmupDur,
  measureDur,
  expectedP99Sec = 0.05,
  gracefulStop = '5s',
}) {
  const mVUs = sizeVUs(rate, expectedP99Sec);
  const wRate = warmupRate && warmupRate > 0 ? warmupRate : Math.max(1, Math.round(rate * 0.5));
  const wVUs = sizeVUs(wRate, expectedP99Sec);
  return {
    warmup: {
      executor: 'constant-arrival-rate',
      rate: wRate,
      timeUnit: '1s',
      duration: warmupDur,
      preAllocatedVUs: wVUs.preAllocatedVUs,
      maxVUs: wVUs.maxVUs,
      gracefulStop,
      tags: { phase: 'warmup' },
    },
    measure: {
      executor: 'constant-arrival-rate',
      rate,
      timeUnit: '1s',
      duration: measureDur,
      startTime: warmupDur,
      preAllocatedVUs: mVUs.preAllocatedVUs,
      maxVUs: mVUs.maxVUs,
      gracefulStop,
      tags: { phase: 'measure' },
    },
  };
}

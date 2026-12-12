import http from 'k6/http';
import exec from 'k6/execution';
import { Counter, Trend } from 'k6/metrics';

// Measurement-phase counters and latency trend (warm-up excluded explicitly).
export const measureReqs = new Counter('lt_measure_reqs');
export const status2xx = new Counter('lt_status_2xx');
export const status429 = new Counter('lt_status_429');
export const status503Shed = new Counter('lt_status_503_shed');
export const status503Other = new Counter('lt_status_503_other');
export const statusOtherNon2xx = new Counter('lt_status_other_non2xx');
export const transportErrors = new Counter('lt_transport_errors');
export const measureLatencyMs = new Trend('lt_measure_duration_ms', true);

// Non-2xx gateway JSON error code breakdown counters (parsed ONLY when res.status < 200 || >= 300).
export const errCodeRateLimitExceeded = new Counter('lt_err_rate_limit_exceeded');
export const errCodeOverloaded = new Counter('lt_err_overloaded');
export const errCodePoolOverloaded = new Counter('lt_err_pool_overloaded');
export const errCodeQueueTimeout = new Counter('lt_err_queue_timeout');
export const errCodeCircuitOpen = new Counter('lt_err_circuit_open');
export const errCodeBadGateway = new Counter('lt_err_bad_gateway');
export const errCodeGatewayTimeout = new Counter('lt_err_gateway_timeout');
export const errCodeLimiterUnavailable = new Counter('lt_err_rate_limiter_unavailable');
export const errCodeOther = new Counter('lt_err_other');

const SHED_CODES = new Set([
  'overloaded',
  'pool_overloaded',
  'queue_timeout',
  'circuit_open',
]);

export function configureExpectedStatuses(allow429, allow503) {
  const allowed = [200];
  if (allow429) {
    allowed.push(429);
  }
  if (allow503) {
    allowed.push(503);
  }
  http.setResponseCallback(http.expectedStatuses(...allowed));
}

export function isMeasurePhase(measureScenarioName = 'measure') {
  const sc = exec.scenario.name;
  return sc === measureScenarioName || sc.startsWith('measure');
}

function parseErrorCode(res) {
  if (!res || typeof res.body !== 'string' || res.body.length === 0 || res.body.length > 4096) {
    return '';
  }
  try {
    const parsed = JSON.parse(res.body);
    return parsed && typeof parsed.error === 'string' ? parsed.error : '';
  } catch (_) {
    return '';
  }
}

function recordErrorCode(code) {
  switch (code) {
    case 'rate_limit_exceeded':
      errCodeRateLimitExceeded.add(1);
      break;
    case 'overloaded':
      errCodeOverloaded.add(1);
      break;
    case 'pool_overloaded':
      errCodePoolOverloaded.add(1);
      break;
    case 'queue_timeout':
      errCodeQueueTimeout.add(1);
      break;
    case 'circuit_open':
      errCodeCircuitOpen.add(1);
      break;
    case 'bad_gateway':
      errCodeBadGateway.add(1);
      break;
    case 'gateway_timeout':
      errCodeGatewayTimeout.add(1);
      break;
    case 'rate_limiter_unavailable':
      errCodeLimiterUnavailable.add(1);
      break;
    default:
      errCodeOther.add(1);
      break;
  }
}

export function recordResponse(res, opts = {}) {
  const inMeasure = opts.wholeRun ? true : isMeasurePhase(opts.measureScenarioName || 'measure');
  if (!inMeasure) {
    return;
  }

  measureReqs.add(1);
  if (res && res.timings && typeof res.timings.duration === 'number') {
    measureLatencyMs.add(res.timings.duration);
  }

  if (!res || res.status === 0) {
    transportErrors.add(1);
    return;
  }

  if (res.status >= 200 && res.status < 300) {
    status2xx.add(1);
    return;
  }

  // Parse the small JSON error body ONLY on the non-2xx path (Rule 8).
  const code = parseErrorCode(res);
  recordErrorCode(code);

  if (res.status === 429) {
    status429.add(1);
    return;
  }
  if (res.status === 503) {
    if (SHED_CODES.has(code)) {
      status503Shed.add(1);
    } else {
      status503Other.add(1);
    }
    return;
  }
  statusOtherNon2xx.add(1);
}

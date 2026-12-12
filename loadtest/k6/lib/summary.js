// Standard threshold builders so k6 v2.2.0 --summary-export always materializes
// phase=measure latency percentiles and measure-scenario dropped_iterations.

export function buildBaseThresholds({
  measureScenario = 'measure',
  requireZeroDrops = true,
  enforceExpectedOK = true,
  allowFailures = false,
} = {}) {
  const t = {
    'http_req_duration{phase:measure}': ['p(99)<60000'],
    'http_reqs{phase:measure}': ['count>=0'],
    'http_req_failed{phase:measure}': [allowFailures ? 'rate>=0' : 'rate==0'],
  };
  if (requireZeroDrops) {
    t[`dropped_iterations{scenario:${measureScenario}}`] = ['count==0'];
  } else {
    t[`dropped_iterations{scenario:${measureScenario}}`] = ['count>=0'];
  }
  if (enforceExpectedOK) {
    t['checks{phase:measure}'] = ['rate>=0'];
  }
  return t;
}

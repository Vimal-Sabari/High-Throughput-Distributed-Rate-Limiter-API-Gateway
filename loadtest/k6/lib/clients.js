import exec from 'k6/execution';
import { envStr } from './config.js';

// Target round-robin selector across multiple gateway replicas without requiring an external LB.
export function pickTarget(targets) {
  if (targets.length === 1) {
    return targets[0];
  }
  const idx = Math.abs(exec.vu.idInTest + exec.scenario.iterationInTest) % targets.length;
  return targets[idx];
}

// Per-request client header builder supporting:
// - none: single gateway client IP
// - hotkey_tb / hotkey_swl / unlim_key: X-API-Key header
// - many_ips: uniform 10,000 synthetic IPs via X-Forwarded-For (requires loadtest overlay trusted proxy)
// - skewed_1pct: 1% single hot IP + 99% across 10,000 distinct IPs
export function buildRequestHeaders(clientMode) {
  const mode = clientMode || envStr('CLIENT_MODE', 'none');
  switch (mode) {
    case 'hotkey_tb':
      return { 'X-API-Key': envStr('API_KEY', 'loadtest-hotkey') };
    case 'hotkey_swl':
      return { 'X-API-Key': envStr('API_KEY_SWL', 'loadtest-hotkey-swl') };
    case 'unlim_key':
      return { 'X-API-Key': envStr('API_KEY_UNLIM', 'loadtest-unlim') };
    case 'unlim_key_swl':
      return { 'X-API-Key': envStr('API_KEY_UNLIM_SWL', 'loadtest-unlim-swl') };
    case 'many_ips': {
      const id = Math.floor(Math.random() * 10000);
      const third = Math.floor(id / 250) + 1;
      const fourth = (id % 250) + 1;
      return { 'X-Forwarded-For': `10.200.${third}.${fourth}` };
    }
    case 'skewed_1pct': {
      if (Math.random() < 0.01) {
        return { 'X-Forwarded-For': '10.200.0.1' };
      }
      const id = Math.floor(Math.random() * 10000);
      const third = Math.floor(id / 250) + 1;
      const fourth = (id % 250) + 1;
      return { 'X-Forwarded-For': `10.200.${third}.${fourth}` };
    }
    default:
      return {};
  }
}

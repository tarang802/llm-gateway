// Added latency: 50 VUs for 60s against the fake provider directly, then 50
// VUs for 60s against the gateway in front of it. k6 cannot see individual
// SSE frames, so TTFT is http_req_waiting (time to the first response byte:
// the fake writes its headers with the first token, the gateway when it
// forwards the first chunk) and total is http_req_duration.
//
// Env: DIRECT (fake base URL), GATEWAY (gateway base URL), KEY (API key),
// HEADER (first line of the results file), OUT (results file path).
import http from 'k6/http';
import { check } from 'k6';

const VUS = 50;
const DURATION = 60; // seconds per target
const body = JSON.stringify({
  model: 'gpt-small', stream: true, max_tokens: 20,
  messages: [{ role: 'user', content: 'Count for me.' }],
});

export const options = {
  summaryTrendStats: ['p(50)', 'p(95)', 'p(99)', 'avg', 'count'],
  scenarios: {
    direct: { executor: 'constant-vus', vus: VUS, duration: `${DURATION}s`, exec: 'direct', tags: { target: 'direct' } },
    gateway: {
      executor: 'constant-vus', vus: VUS, duration: `${DURATION}s`, startTime: `${DURATION + 5}s`,
      exec: 'gateway', tags: { target: 'gateway' },
    },
  },
  // Thresholds that always pass, declared so the summary has per-target sub-metrics.
  thresholds: {
    'http_req_waiting{target:direct}': ['p(99)>=0'],
    'http_req_waiting{target:gateway}': ['p(99)>=0'],
    'http_req_duration{target:direct}': ['p(99)>=0'],
    'http_req_duration{target:gateway}': ['p(99)>=0'],
    'checks{target:direct}': ['rate>=0'],
    'checks{target:gateway}': ['rate>=0'],
  },
};

function call(url, headers) {
  const res = http.post(url, body, {
    headers: Object.assign({ 'Content-Type': 'application/json' }, headers),
    timeout: '30s',
  });
  check(res, { 'stream completed': (r) => r.status === 200 && r.body.includes('data: [DONE]') });
}

export function direct() {
  call(`${__ENV.DIRECT}/v1/chat/completions`, {});
}

export function gateway() {
  call(`${__ENV.GATEWAY}/v1/chat/completions`, { Authorization: `Bearer ${__ENV.KEY}` });
}

function ms(v) {
  return v.toFixed(2);
}

export function handleSummary(data) {
  const m = (name) => data.metrics[name].values;
  const row = (label, t) => ({
    label,
    w: m(`http_req_waiting{target:${t}}`),
    d: m(`http_req_duration{target:${t}}`),
    c: m(`checks{target:${t}}`),
  });
  const a = row('fake provider (direct)', 'direct');
  const b = row('gateway (full)', 'gateway');
  const lines = [
    __ENV.HEADER || '',
    '',
    `k6 in a grafana/k6 container on Docker Desktop, reaching the binaries on the host through host.docker.internal. ` +
      `${VUS} constant VUs per target for ${DURATION}s, targets run one after the other. Requests stream 20 tokens. ` +
      'TTFT = http_req_waiting (time to first response byte), total = http_req_duration (until the response body ends, ' +
      'which for the gateway includes the budget settle after `[DONE]`). Both targets pay the same container-to-host hop.',
    '',
    '| target | requests | completed % | TTFT p50 ms | TTFT p95 ms | TTFT p99 ms | total p50 ms | total p95 ms | total p99 ms |',
    '|---|---|---|---|---|---|---|---|---|',
  ];
  for (const r of [a, b]) {
    lines.push(
      `| ${r.label} | ${r.d.count} | ${(100 * r.c.rate).toFixed(2)} | ${ms(r.w['p(50)'])} | ${ms(r.w['p(95)'])} | ` +
        `${ms(r.w['p(99)'])} | ${ms(r.d['p(50)'])} | ${ms(r.d['p(95)'])} | ${ms(r.d['p(99)'])} |`,
    );
  }
  const diff = (k, p) => {
    const v = b[k][p] - a[k][p];
    return (v >= 0 ? '+' : '') + ms(v);
  };
  lines.push(
    `| added by gateway | | | ${diff('w', 'p(50)')} | ${diff('w', 'p(95)')} | ${diff('w', 'p(99)')} | ` +
      `${diff('d', 'p(50)')} | ${diff('d', 'p(95)')} | ${diff('d', 'p(99)')} |`,
  );
  const out = {};
  out[__ENV.OUT || '/out/latency-k6.md'] = lines.join('\n') + '\n';
  out.stdout = lines.join('\n') + '\n';
  return out;
}

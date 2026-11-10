// Concurrent streams: ramp to 5,000 VUs, each holding one slow stream (the
// slow fake provider emits one token per second, 60 tokens), while one probe
// VU reads the gateway's /metrics every second. Records the peak of
// gateway_active_streams and go_memstats_heap_inuse_bytes at that peak.
//
// Env: GATEWAY (gateway base URL), KEY (API key), HEADER, OUT, TARGET (peak
// VUs, default 5000), RAMP (ramp seconds, default 120), HOLD (seconds at
// peak, default 45).
import http from 'k6/http';
import { check, sleep } from 'k6';
import { Gauge } from 'k6/metrics';

const TARGET = parseInt(__ENV.TARGET || '5000', 10);
const RAMP = parseInt(__ENV.RAMP || '120', 10);
const HOLD = parseInt(__ENV.HOLD || '45', 10);
const body = JSON.stringify({
  model: 'gpt-slow', stream: true, max_tokens: 60,
  messages: [{ role: 'user', content: 'Count slowly.' }],
});

const peakActive = new Gauge('peak_active_streams');
const peakHeap = new Gauge('heap_inuse_at_peak');
const idleHeap = new Gauge('heap_inuse_idle');
let maxSeen = -1;
let sawIdle = false;

export const options = {
  summaryTrendStats: ['p(50)', 'p(99)', 'max', 'count'],
  scenarios: {
    streams: {
      executor: 'ramping-vus', exec: 'stream', startVUs: 0, gracefulRampDown: '90s',
      stages: [
        { duration: `${RAMP}s`, target: TARGET },
        { duration: `${HOLD}s`, target: TARGET },
        { duration: '5s', target: 0 },
      ],
    },
    probe: { executor: 'constant-vus', exec: 'probe', vus: 1, duration: `${RAMP + HOLD + 70}s` },
  },
  thresholds: { 'checks{scenario:streams}': ['rate>=0'] },
};

export function stream() {
  const res = http.post(`${__ENV.GATEWAY}/v1/chat/completions`, body, {
    headers: { 'Content-Type': 'application/json', Authorization: `Bearer ${__ENV.KEY}` },
    timeout: '180s',
  });
  check(res, { 'stream completed': (r) => r.status === 200 && r.body.includes('data: [DONE]') });
}

function metric(text, name) {
  const m = text.match(new RegExp(`^${name} (\\S+)$`, 'm'));
  return m ? parseFloat(m[1]) : NaN;
}

export function probe() {
  const res = http.get(`${__ENV.GATEWAY}/metrics`, { tags: { name: 'metrics' } });
  if (res.status === 200) {
    const active = metric(res.body, 'gateway_active_streams');
    const heap = metric(res.body, 'go_memstats_heap_inuse_bytes');
    if (!sawIdle) {
      idleHeap.add(heap);
      sawIdle = true;
    }
    if (active > maxSeen) {
      maxSeen = active;
      peakActive.add(active);
      peakHeap.add(heap);
    }
  }
  sleep(1);
}

export function handleSummary(data) {
  const v = (n) => (data.metrics[n] ? data.metrics[n].values.value : NaN);
  const active = v('peak_active_streams');
  const heap = v('heap_inuse_at_peak');
  const idle = v('heap_inuse_idle');
  const checks = data.metrics['checks{scenario:streams}'].values;
  const kib = (b) => (b / 1024).toFixed(1);
  const mib = (b) => (b / 1048576).toFixed(1);
  const lines = [
    __ENV.HEADER || '',
    '',
    `k6 in a grafana/k6 container on Docker Desktop, through host.docker.internal: ramp to ${TARGET} VUs over ${RAMP}s, ` +
      `hold ${HOLD}s. Each VU holds one stream from a fake provider that emits 1 token/s for 60 tokens. ` +
      'One probe VU scrapes /metrics every second; the row is the sample with the most active streams.',
    '',
    '| target VUs | peak gateway_active_streams | heap in use at peak (MiB) | heap / active stream (KiB) | ' +
      'heap idle (MiB) | (heap − idle) / active stream (KiB) | streams completed % | stream requests |',
    '|---|---|---|---|---|---|---|---|',
    `| ${TARGET} | ${active} | ${mib(heap)} | ${kib(heap / active)} | ${mib(idle)} | ${kib((heap - idle) / active)} | ` +
      `${(100 * checks.rate).toFixed(2)} | ${checks.passes + checks.fails} |`,
  ];
  const out = {};
  out[__ENV.OUT || '/out/concurrency-k6.md'] = lines.join('\n') + '\n';
  out.stdout = lines.join('\n') + '\n';
  return out;
}

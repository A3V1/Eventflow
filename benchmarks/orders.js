import http from 'k6/http';
import exec from 'k6/execution';
import { check, sleep } from 'k6';

const buyers = Number(__ENV.BUYERS);
const skus = (__ENV.SALE_SKU || '').split(',');
const paced = __ENV.PACED === '1';
const vus = Math.min(buyers, paced ? 8 : 32);
if (!skus.every(key => /^bench-[a-f0-9]{32}(-[0-9]{4})?$/.test(key)) ||
    !Number.isInteger(buyers) || buyers < 1 || buyers % skus.length) {
  throw new Error('Use the benchmark launcher to provision a fresh sale');
}

export const options = {
  scenarios: {
    sale: {
      executor: 'shared-iterations',
      vus,
      iterations: buyers,
      maxDuration: '10m',
    },
  },
  thresholds: {
    checks: ['rate==1'],
    http_req_failed: ['rate==0'],
    iterations: ['count==' + buyers],
  },
  summaryTrendStats: ['p(50)', 'p(95)', 'p(99)', 'max'],
};

export default function () {
  const sku = skus[exec.scenario.iterationInTest % skus.length];
  const response = http.post('http://127.0.0.1:8080/orders',
    JSON.stringify({ sku, quantity: 1 }), {
      headers: {
        'Content-Type': 'application/json',
        'X-API-Key': __ENV.API_KEY,
        'Idempotency-Key': sku + '.' + exec.scenario.iterationInTest,
      },
      timeout: '10s',
      redirects: 0,
    });
  check(response, {
    'fresh checkout': r => r.status === 202 && !!r.json('id') && r.json('sku') === sku,
  });
  // Leave time to crash and restart a service while buyers keep arriving.
  if (paced) sleep(0.08);
}

export function handleSummary(data) {
  const metrics = data.metrics;
  const report = {
    sku: skus[0], skus, buyers, vus,
    requests: metrics.http_reqs.values.count,
    requestsPerSecond: metrics.http_reqs.values.rate,
    failedRequests: metrics.http_req_failed.values.passes,
    accepted: metrics.checks.values.passes,
    httpMs: metrics.http_req_duration.values,
  };
  return { [__ENV.SUMMARY_FILE]: JSON.stringify(report, null, 2) };
}

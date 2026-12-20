import http from 'k6/http';
import exec from 'k6/execution';
import { check, sleep } from 'k6';
import { Counter, Trend } from 'k6/metrics';

const buyers = Number(__ENV.BUYERS);
const skus = (__ENV.SALE_SKU || '').split(',');
const paced = __ENV.PACED === '1';
const parallel = Number(__ENV.PARALLEL_CHECKOUTS || 0);
const vus = Math.min(buyers, paced ? 8 : 32);
const busy = new Counter('gateway_busy');
const refused = new Counter('connection_refused');
const retried = new Counter('buyers_retried');
const checkout = new Trend('checkout_ms', true);
if (!skus.every(key => /^bench-[a-f0-9]{32}(-[0-9]{4})?$/.test(key)) ||
    !Number.isInteger(buyers) || buyers < 1 || buyers % skus.length ||
    !Number.isInteger(parallel) || parallel < 0 || parallel > 64 ||
    (parallel && (paced || buyers % (vus * parallel)))) {
  throw new Error('Use the benchmark launcher to provision a fresh sale');
}

export const options = {
  // Each VU submits up to 64 requests concurrently. Keep that many idle
  // connections for its next group instead of exhausting client ports.
  ...(parallel && { batch: parallel, batchPerHost: parallel }),
  scenarios: {
    sale: {
      executor: parallel ? 'per-vu-iterations' : 'shared-iterations',
      vus,
      iterations: parallel ? buyers / (vus * parallel) : buyers,
      maxDuration: '10m',
    },
  },
  thresholds: {
    checks: ['rate==1'],
    ...(!parallel && { http_req_failed: ['rate==0'] }),
    iterations: ['count==' + buyers / (parallel || 1)],
  },
  summaryTrendStats: ['p(50)', 'p(95)', 'p(99)', 'max'],
};

function request(index) {
  const sku = skus[index % skus.length];
  return {
    sku, body: JSON.stringify({ sku, quantity: 1 }), params: {
      headers: {
        'Content-Type': 'application/json',
        'X-API-Key': __ENV.API_KEY,
        'Idempotency-Key': sku + '.' + index,
      },
      timeout: '10s',
      redirects: 0,
    },
  };
}

const url = 'http://127.0.0.1:8080/orders';

function checkOrder(response, sku) {
  check(response, {
    'fresh checkout': r => r.status === 202 && !!r.json('id') && r.json('sku') === sku,
  });
}

// Retry only connection refusals and gateway busy. Other 503s, timeouts and duplicate
// responses are failures. Use a timer so sibling checkouts can keep running.
async function submit(index) {
  const { sku, body, params } = request(index);
  const start = Date.now();
  let connections = 0;
  for (let attempt = 0; ; attempt++) {
    const response = await http.asyncRequest('POST', url, body, params);
    const dialRefused = response.status === 0 && response.error_code === 1212;
    const gatewayBusy = response.status === 503 && response.json('error') === 'gateway busy';
    if ((!dialRefused && !gatewayBusy) || attempt === 12) {
      checkout.add(Date.now() - start);
      busy.add(attempt - connections);
      refused.add(connections);
      retried.add(attempt > 0 ? 1 : 0);
      checkOrder(response, sku);
      return;
    }
    if (dialRefused) connections++;
    const delay = Math.min(1000, 25 * 2 ** attempt) * (0.5 + Math.random());
    await new Promise(resolve => setTimeout(resolve, delay));
  }
}

export default function () {
  const iteration = exec.scenario.iterationInTest;
  if (parallel) {
    return Promise.all(Array.from({ length: parallel }, (_, i) => submit(iteration * parallel + i)));
  }
  const { sku, body, params } = request(iteration);
  checkOrder(http.post(url, body, params), sku);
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
  if (parallel) {
    report.concurrency = vus * parallel;
    report.busyRetries = metrics.gateway_busy.values.count;
    report.connectionRetries = metrics.connection_refused.values.count;
    report.buyersRetried = metrics.buyers_retried.values.count;
    report.checkoutMs = metrics.checkout_ms.values;
    report.acceptedPerSecond = report.accepted / (data.state.testRunDurationMs / 1000);
  }
  return { [__ENV.SUMMARY_FILE]: JSON.stringify(report, null, 2) };
}

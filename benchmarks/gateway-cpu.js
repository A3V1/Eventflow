// Exercise CPU scaling on the local cluster without changing any business data.
// This is a synthetic metrics workload, not an order-throughput benchmark.
import http from 'k6/http';

export const options = {
  scenarios: {
    metrics: {
      executor: 'constant-arrival-rate',
      rate: 150,
      timeUnit: '1s',
      duration: '75s',
      preAllocatedVUs: 12,
      maxVUs: 20,
    },
  },
  discardResponseBodies: true,
  thresholds: { http_req_failed: ['rate<0.01'] },
};

export default function () {
  http.get('http://127.0.0.1:8080/metrics', { timeout: '2s' });
}

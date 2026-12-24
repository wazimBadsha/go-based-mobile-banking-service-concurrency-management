import http from 'k6/http';
import { check } from 'k6';

const BASE_URL = __ENV.BASE_URL || 'http://localhost:8080';

export const options = {
  scenarios: {
    steady_transfers: {
      executor: 'constant-vus',
      vus: 50,
      duration: '15s',
    },
  },
  thresholds: {
    http_req_duration: ['p(95)<100', 'p(99)<250'],
    http_req_failed: ['rate<0.01'],
  },
};

export default function () {
  const key = `k6-${__VU}-${__ITER}`;
  const fromAcc = (__ITER % 2 === 0) ? 'ACC-1001' : 'ACC-1002';
  const toAcc = (__ITER % 2 === 0) ? 'ACC-1002' : 'ACC-1001';
  const payload = JSON.stringify({
    from_account_id: fromAcc,
    to_account_id: toAcc,
    amount_paise: 100,
    currency: 'INR',
  });

  const res = http.post(`${BASE_URL}/api/v1/transfers`, payload, {
    headers: {
      'Content-Type': 'application/json',
      'Idempotency-Key': key,
    },
  });

  check(res, {
    'status is 201 or 200': (r) => r.status === 201 || r.status === 200,
  });
}

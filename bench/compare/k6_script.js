import http from 'k6/http';
import { check } from 'k6';

const target = __ENV.K6_TARGET || 'http://127.0.0.1:8088/http/echo';
const duration = __ENV.K6_DURATION || '10s';
const rate = Number(__ENV.K6_RATE || 200);

export const options = {
  scenarios: {
    constant: {
      executor: 'constant-arrival-rate',
      rate: rate,
      timeUnit: '1s',
      duration: duration,
      preAllocatedVUs: 20,
      maxVUs: 50,
    },
  },
};

export default function () {
  const res = http.get(target);
  check(res, { 'status 200': (r) => r.status === 200 });
}
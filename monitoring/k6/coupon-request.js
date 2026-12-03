// 쿠폰 발급 요청 부하 테스트
//
//   docker compose -f docker-compose.loadtest.yml run --rm k6 run /scripts/coupon-request.js
//   옵션: -e RATE=300 (초당 요청)  -e DURATION=1m  -e PROMOTION_ID=1  -e MAX_VUS=500
//
// 매 요청마다 다른 userId(1 부터)를 쓴다. reset.sh 가 시드한 유저 수(기본 30만)를 넘기지 않게 RATE × DURATION 을 잡는다.
// 누적 한도(loadtest 프로필 100만)가 차면 서버가 429(COUPON_ISSUANCE_CLOSED)를 돌려주는데,
// 이건 정상 응답으로 본다. 그 외 상태(5xx 등)는 실패로 집계된다.
import http from 'k6/http';
import { check } from 'k6';
import exec from 'k6/execution';

const BASE_URL = __ENV.BASE_URL || 'http://nginx';
const RATE = Number(__ENV.RATE || 200);
const DURATION = __ENV.DURATION || '1m';
const PROMOTION_ID = Number(__ENV.PROMOTION_ID || 1);
const MAX_VUS = Number(__ENV.MAX_VUS || 500);
const USER_ID_OFFSET = Number(__ENV.USER_ID_OFFSET || 1);

http.setResponseCallback(http.expectedStatuses(200, 429));

export const options = {
  scenarios: {
    coupon_request: {
      executor: 'constant-arrival-rate',
      rate: RATE,
      timeUnit: '1s',
      duration: DURATION,
      preAllocatedVUs: Math.min(RATE, MAX_VUS),
      maxVUs: MAX_VUS,
    },
  },
  thresholds: {
    http_req_failed: ['rate<0.01'],
    http_req_duration: ['p(95)<500'],
  },
};

export default function () {
  const userId = USER_ID_OFFSET + exec.scenario.iterationInTest;
  const res = http.post(
    `${BASE_URL}/api/v1/coupons/request`,
    JSON.stringify({ userId, promotionId: PROMOTION_ID }),
    { headers: { 'Content-Type': 'application/json' }, tags: { name: 'coupon_request' } },
  );
  check(res, {
    'accepted or closed': (r) => r.status === 200 || r.status === 429,
  });
}

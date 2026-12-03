#!/bin/sh
# 다음 부하 테스트를 위해 상태를 비우고 시드 데이터를 넣는다.
#  - mailpit 수신함 비우기
#  - Redis 전체 삭제 (발급 큐, 누적 카운터, 유저 중복 키, 지연 큐, 리스너 중복 처리 표시)
#  - coupon DB 재생성 → app 재시작 (JPA ddl-auto / Spring Batch 스키마 재생성, 멈춘 발급 스케줄러 재기동)
#  - 시드: 유저 1..SEED_USERS (k6 의 userId 가 1 부터 올라감), 프로모션 1
#    (Stats 리스너는 유저·프로모션이, Notification 리스너는 유저가 있어야 정상 처리된다)
#  - consumer 재시작 (DB 가 새로 만들어졌으니 커넥션 풀을 새로 잡게)
#
#   SEED_USERS=500000 sh monitoring/reset.sh
set -e
# localhost 대신 127.0.0.1: Windows 에서 localhost 가 ::1 로 가면 wslrelay 가 가로채 응답 없이 멈춘다
cd "$(dirname "$0")/.."
DC="docker compose -f docker-compose.loadtest.yml"
SEED_USERS=${SEED_USERS:-300000}

$DC exec -T redis redis-cli FLUSHALL
curl -sf -m 5 -X DELETE http://127.0.0.1:8025/api/v1/messages > /dev/null || true   # mailpit 수신함 비우기
$DC exec -T mysql mysql -uroot -ploadtest -e "DROP DATABASE IF EXISTS coupon; CREATE DATABASE coupon;" 2>/dev/null
$DC restart app

echo "app 기동 대기..."
until [ "$($DC exec -T mysql mysql -uroot -ploadtest -N -e \
  "select count(*) from information_schema.tables where table_schema='coupon' and table_name in ('users_coupon','coupon_metadata')" 2>/dev/null)" = "2" ]; do
  sleep 2
done
until curl -sf -m 3 http://127.0.0.1:8080/actuator/health > /dev/null; do sleep 2; done

echo "시드: 유저 ${SEED_USERS}명, 프로모션 1"
$DC exec -T mysql mysql -uroot -ploadtest coupon 2>/dev/null <<SQL
SET SESSION cte_max_recursion_depth = 10000000;
INSERT INTO users_coupon (user_id, user_name, user_fcm_token, user_email, user_gender, user_age_group)
WITH RECURSIVE seq(n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM seq WHERE n < ${SEED_USERS})
SELECT n, CONCAT('user', n), '', CONCAT('u', n, '@loadtest.local'),
       IF(n % 2 = 0, 'M', 'F'), CONCAT((n % 5 + 2) * 10, 's')
FROM seq;
INSERT INTO coupon_metadata (promotion_id, publisher_id, name, value, total_capacity, issued_count, start_date, expiry_date)
VALUES (1, 1, 'loadtest', 1000, ${SEED_USERS}, 0, NOW(), NOW() + INTERVAL 30 DAY);
SQL

$DC restart consumer
echo "reset done."

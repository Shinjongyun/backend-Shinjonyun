#!/bin/sh
# 다음 부하 테스트를 위해 상태를 비우고 시드 데이터를 넣는다.
#  - mailpit 수신함 비우기
#  - Redis 전체 삭제 (발급 큐, 누적 카운터, 유저 중복 키, 지연 큐, 리스너 중복 처리 표시)
#  - coupon DB 재생성 → app 재시작 (JPA ddl-auto / Spring Batch 스키마 재생성, 멈춘 발급 스케줄러 재기동)
#  - 시드: 유저 1..SEED_USERS (k6 의 userId 가 1 부터 올라감), 프로모션 1
#    (Stats 리스너는 유저·프로모션이, Notification 리스너는 유저가 있어야 정상 처리된다)
#  - Kafka consumer 그룹 전부 삭제 (consumer 를 먼저 멈춘 뒤). 지난 테스트의 lag 이나 안 쓰는 그룹이 Grafana 에 남지 않게.
#    consumer 는 auto-offset-reset=latest 라 다시 붙어도 토픽에 남은 지난 메시지를 처리하지 않는다
#  - coupon-issued 토픽을 파티션 = consumer 인스턴스 수(PARTITIONS 로 지정 가능)로 다시 만들고, app/consumer 를 같은 값으로 재생성
#  - app JVM 워밍업 (k6 로 요청 API 를 WARMUP_RATE × WARMUP_DURATION 만큼, 전부 429 로 끝나게) → Redis 다시 비움
#  - consumer 다시 기동 (DB 가 새로 만들어졌으니 커넥션 풀을 새로 잡게) → 전원 그룹 참여 대기
#  - consumer JVM 워밍업 (실제 발급 경로로 CONSUMER_WARMUP 건 흘려 처리시킨 뒤 쿠폰 · outbox · Redis · mailpit 정리)
#
#   SEED_USERS=500000 sh monitoring/reset.sh
#   WARMUP_DURATION=0 CONSUMER_WARMUP=0 sh monitoring/reset.sh   (워밍업 생략)
#   PARTITIONS=6 sh monitoring/reset.sh                         (파티션 수 직접 지정, 기본 = consumer 수)
#   consumer 수는 먼저 scale 로 맞춘 뒤 이 스크립트를 돌린다: docker compose -f docker-compose.loadtest.yml up -d --scale consumer=3
set -e
# localhost 대신 127.0.0.1: Windows 에서 localhost 가 ::1 로 가면 wslrelay 가 가로채 응답 없이 멈춘다
cd "$(dirname "$0")/.."
DC="docker compose -f docker-compose.loadtest.yml"
SEED_USERS=${SEED_USERS:-300000}
KAFKA_GROUPS="/opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server localhost:9092"
export MSYS_NO_PATHCONV=1   # Git Bash 가 /opt/... 를 Windows 경로로 바꾸지 않게

# coupon-issued 파티션 수 = consumer 인스턴스 수 (PARTITIONS= 로 직접 지정 가능).
# 같은 값을 app/consumer 에 환경변수로 넘긴다: 기동 시 KafkaAdmin 이 설정값까지 파티션을 늘리려 하기 때문.
CONSUMER_COUNT=$($DC ps -q consumer | wc -l | tr -d ' ')
[ "$CONSUMER_COUNT" -ge 1 ] || CONSUMER_COUNT=1
PARTITIONS=${PARTITIONS:-$CONSUMER_COUNT}
export COUPON_ISSUED_PARTITIONS=$PARTITIONS
echo "consumer ${CONSUMER_COUNT}개, coupon-issued 파티션 ${PARTITIONS}개"

# 그룹은 멤버가 없어야 지울 수 있으므로 consumer 부터 멈춘다. 토픽을 다시 만들므로 발행하는 app 도 멈춘다
$DC stop consumer app
echo "Kafka consumer 그룹 삭제..."
# consumer 가 정상 종료되지 못하면 broker 는 세션 만료(session.timeout.ms 기본 45초)까지 그룹을 '사용 중'으로 본다.
# --delete 는 실패해도 exit 0 일 수 있으므로, 목록이 실제로 비었는지 보고 최대 90초 재시도한다.
# 그룹이 남으면 지난 테스트의 offset·lag 이 다음 테스트로 넘어가 결과가 섞이므로 실패로 끝낸다.
for i in $(seq 1 30); do
  KAFKA_GROUP_LIST=$($DC exec -T kafka $KAFKA_GROUPS --list 2>/dev/null | tr -d '\r')
  [ -z "$KAFKA_GROUP_LIST" ] && break
  for g in $KAFKA_GROUP_LIST; do
    $DC exec -T kafka $KAFKA_GROUPS --delete --group "$g" > /dev/null 2>&1 || true
  done
  sleep 3
done
KAFKA_GROUP_LIST=$($DC exec -T kafka $KAFKA_GROUPS --list 2>/dev/null | tr -d '\r')
if [ -n "$KAFKA_GROUP_LIST" ]; then
  echo "Kafka consumer 그룹 삭제 실패 (남은 그룹: $(echo $KAFKA_GROUP_LIST)). consumer 가 완전히 멈췄는지 확인 후 다시 실행" >&2
  exit 1
fi
echo "Kafka consumer 그룹 삭제 완료"

# Kafka 는 파티션을 줄일 수 없으므로 토픽을 지우고 PARTITIONS 개로 다시 만든다
KAFKA_TOPICS="/opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092"
$DC exec -T kafka $KAFKA_TOPICS --delete --if-exists --topic coupon-issued > /dev/null 2>&1 || true
for i in $(seq 1 30); do   # 삭제는 비동기라 목록에서 사라질 때까지 기다린다
  $DC exec -T kafka $KAFKA_TOPICS --list 2>/dev/null | tr -d '\r' | grep -qx coupon-issued || break
  sleep 2
done
$DC exec -T kafka $KAFKA_TOPICS --create --topic coupon-issued --partitions "$PARTITIONS" --replication-factor 1 > /dev/null
echo "coupon-issued 토픽 재생성: $($DC exec -T kafka $KAFKA_TOPICS --describe --topic coupon-issued 2>/dev/null | tr -d '\r' | grep -oE 'PartitionCount: [0-9]+')"

$DC exec -T redis redis-cli FLUSHALL
curl -sf -m 5 -X DELETE http://127.0.0.1:8025/api/v1/messages > /dev/null || true   # mailpit 수신함 비우기
$DC exec -T mysql mysql -uroot -ploadtest -e "DROP DATABASE IF EXISTS coupon; CREATE DATABASE coupon;" 2>/dev/null
# restart 가 아니라 다시 만들어야 COUPON_ISSUED_PARTITIONS 환경변수가 반영된다
$DC up -d --no-deps --force-recreate app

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

# JVM 워밍업: app 을 막 재시작해서 JIT 가 안 된 상태로 측정하면 처리량이 1/3 수준으로 나온다
# (실측: 500rps 목표에 cold 130~230rps → 워밍업 후 약 500rps).
# 누적 카운터를 아주 큰 값으로 채워 두면 같은 API 가 전부 429(한도 초과)로 끝나므로
# 재고 · 발급 큐 · DB 를 건드리지 않고 Controller / Jackson / Lettuce / Lua 경로를 JIT 컴파일시킬 수 있다.
# 끝나면 Redis 를 다시 비운다. 끄려면 WARMUP_DURATION=0
WARMUP_RATE=${WARMUP_RATE:-500}
WARMUP_DURATION=${WARMUP_DURATION:-60s}
if [ "$WARMUP_DURATION" != "0" ]; then
  echo "워밍업: ${WARMUP_RATE}rps × ${WARMUP_DURATION} (전부 429 로 끝나는 요청)"
  $DC exec -T redis redis-cli SET coupon:request:count 999999999 > /dev/null
  $DC run --rm --no-deps k6 run -q -e RATE="$WARMUP_RATE" -e DURATION="$WARMUP_DURATION" \
    -e USER_ID_OFFSET=1 /scripts/coupon-request.js > /dev/null 2>&1 || true
  sleep 5   # 마지막 C2 컴파일이 끝나도록
  $DC exec -T redis redis-cli FLUSHALL > /dev/null
fi

$DC up -d --no-deps --force-recreate --scale consumer="$CONSUMER_COUNT" consumer   # 파티션 환경변수 반영

# consumer 가 모든 리스너 그룹에 붙을 때까지 기다린다 (인스턴스 수 = 그룹별 멤버 수)
CONSUMER_COUNT=$($DC ps -q consumer | wc -l | tr -d ' ')
LISTENER_GROUPS="notification-service sse-service stats-service"
echo "consumer ${CONSUMER_COUNT}개 그룹 참여 대기..."
for i in $(seq 1 90); do
  MEMBERS=$($DC exec -T kafka $KAFKA_GROUPS --describe --all-groups --members 2>/dev/null | tr -d '\r' \
    | awk '{c[$1]++} END{for(g in c) print g, c[g]}')
  ok=1
  for g in $LISTENER_GROUPS; do
    [ "$(echo "$MEMBERS" | awk -v g="$g" '$1==g{print $2}')" = "$CONSUMER_COUNT" ] || ok=0
  done
  [ $ok = 1 ] && break
  sleep 2
done
[ $ok = 1 ] || { echo "consumer 그룹 참여 대기 시간 초과" >&2; exit 1; }

# consumer JVM 워밍업: consumer 도 매번 새로 띄우므로 cold 상태로 측정하면 처리 시간의 상당 부분(실측 약 40% CPU)을
# JIT 컴파일이 차지하고, 인스턴스마다 따로 치르는 비용이라 consumer 를 늘려도 처리량이 비례해서 늘지 않는다.
# 발급 큐에 CONSUMER_WARMUP 건을 넣어 배치 → outbox → Kafka → 리스너 3개를 실제로 돌린 뒤 결과를 지운다:
#   쿠폰 · outbox 테이블 TRUNCATE, Redis 전체 삭제(통계 · 중복 처리 표시 · 발급 카운터), mailpit 비우기.
# consumer 그룹 offset 은 끝까지 커밋된 상태라 다음 테스트는 lag 0 에서 시작한다.
# 유저는 측정 구간(1부터)과 겹치지 않게 CONSUMER_WARMUP_OFFSET 부터 쓴다. 건수는 발급 한도(max-total) 보다 작아야 한다
# (발급 스케줄러는 DB 발급 수가 한도에 닿으면 멈춘다). 끄려면 CONSUMER_WARMUP=0
CONSUMER_WARMUP=${CONSUMER_WARMUP:-3000}
CONSUMER_WARMUP_OFFSET=${CONSUMER_WARMUP_OFFSET:-250001}
if [ "$CONSUMER_WARMUP" != "0" ]; then
  echo "consumer 워밍업: ${CONSUMER_WARMUP}건 (발급 큐 → 배치 → Kafka → 리스너)"
  end_offsets() {   # 리스너 그룹 하나 기준 coupon-issued 의 log-end-offset 합 / lag 합
    $DC exec -T kafka $KAFKA_GROUPS --describe --all-groups 2>/dev/null | tr -d '\r' \
      | awk -v want="$1" '$2=="coupon-issued" && $1 ~ /^(notification|sse|stats)-service$/ {e[$1]+=$5; l+=$6} END{if(want=="end") print e["notification-service"]+0; else print l+0}'
  }
  BASE_END=$(end_offsets end)
  # API 를 거치지 않고 발급 큐에 바로 넣는다. API 로 보내면 200 응답이 Grafana 'Total Request'(200 누적)에 섞인다.
  # API 경로는 위의 429 워밍업으로 이미 데워져 있고, 여기서는 배치 → outbox → Kafka → 리스너 경로를 데운다.
  $DC exec -T redis redis-cli EVAL \
    "for i = tonumber(ARGV[1]), tonumber(ARGV[2]) do redis.call('RPUSH', KEYS[1], i .. ':1') end return 1" \
    1 coupon:request:queue "$CONSUMER_WARMUP_OFFSET" "$((CONSUMER_WARMUP_OFFSET + CONSUMER_WARMUP - 1))" > /dev/null
  ACCEPTED=$CONSUMER_WARMUP
  # 접수된 건이 전부 Kafka 로 나가고(log-end-offset 증가) 세 그룹 lag 이 0 이 될 때까지 (최대 15분)
  for i in $(seq 1 180); do
    produced=$(( $(end_offsets end) - BASE_END ))
    lag=$(end_offsets lag)
    [ "$produced" -ge "${ACCEPTED:-0}" ] && [ "$lag" = "0" ] && break
    [ $((i % 12)) = 0 ] && echo "  ... 발행 ${produced}/${ACCEPTED}, 남은 lag ${lag}"
    sleep 5
  done
  [ "$produced" -ge "${ACCEPTED:-0}" ] && [ "$lag" = "0" ] || { echo "consumer 워밍업이 끝나지 않음 (발행 ${produced}/${ACCEPTED}, lag ${lag})" >&2; exit 1; }
  echo "  처리 완료 (${ACCEPTED}건) → 워밍업 데이터 삭제"
  $DC exec -T mysql mysql -uroot -ploadtest coupon \
    -e "TRUNCATE TABLE coupons_coupon; TRUNCATE TABLE coupon_issuance_outbox_event;" 2>/dev/null
  $DC exec -T redis redis-cli FLUSHALL > /dev/null
  curl -sf -m 5 -X DELETE http://127.0.0.1:8025/api/v1/messages > /dev/null || true
fi
echo "reset done."

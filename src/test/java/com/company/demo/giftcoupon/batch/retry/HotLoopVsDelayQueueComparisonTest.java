package com.company.demo.giftcoupon.batch.retry;

import com.company.demo.common.constant.RedisKey;
import com.company.demo.common.report.ReportFiles;
import com.company.demo.common.report.TextTable;
import lombok.extern.slf4j.Slf4j;
import org.junit.jupiter.api.*;
import org.springframework.data.redis.connection.RedisConnection;
import org.springframework.data.redis.connection.lettuce.LettuceConnectionFactory;
import org.springframework.data.redis.core.RedisTemplate;
import org.springframework.data.redis.serializer.StringRedisSerializer;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

/**
 * 핫 루프(방법 A: 실패 건을 발급 큐에 바로 다시 넣음) vs Redis 지연 큐(방법 B: 현재 구조) 비교.
 *
 * <h3>측정 방식 (가상 시계 시뮬레이션)</h3>
 * <ul>
 *   <li>Redis 와 Lua 스크립트(retry_schedule.lua / retry_move_due.lua)는 실제 것을 쓴다. 시각만 가상 시계로 넘긴다.</li>
 *   <li>발급 스케줄러는 1초마다 tick: 발급 큐에 건이 있으면 배치 1회 실행으로 센다.</li>
 *   <li>지연 큐 이동 스케줄러는 10초마다 tick (방법 B 만).</li>
 *   <li>배치의 DB 쓰기는 모델이다. DB 장애 중에는 chunk(10건)마다 chunk 쓰기 1번(첫 건에서 실패) + scan 10번 = 11번 후 실패,
 *       회복 후에는 건마다 1번에 성공. (Step retry 없음 — CouponRequestJobConfig)</li>
 * </ul>
 * 실제 10분·40분을 기다리지 않고, 장애 동안 DB 에 가는 쓰기 시도 수와 회복 후 처리 지연을 비교한다.
 *
 * 실측은 RealDbOutageSqlCountTest (real-db-outage.md) 를 본다. 이 테스트는 지연 큐 백오프 타이밍(실제 Lua)과 쓰기 수의 대략적인 비율을 본다.
 *
 * 사전 조건: localhost:6379 Redis (DB 15 사용, {@link IsolatedRedis}). 없으면 skip.
 */
@Slf4j
@DisplayName("핫 루프 vs Redis 지연 큐 비교 (가상 시계 · 실제 Redis Lua)")
class HotLoopVsDelayQueueComparisonTest {

    private static final int ITEMS = 100;
    private static final int CHUNK_SIZE = 10;               // CouponRequestJobConfig chunk(10)
    private static final int ISSUE_TICK_SEC = 1;            // CouponRequestJobScheduler 1초
    private static final int MOVE_TICK_SEC = 10;            // CouponIssueRetryScheduler 10초
    private static final long BASE_EPOCH = 1_000_000_000_000L;
    /** 실측이 아닌 모델 값임을 이름에 드러낸다 (chunk 마다 chunk 쓰기 1 + scan 건수) */
    private static final String WRITE_METRIC = "장애 중 DB 쓰기 시도 (모델: chunk 쓰기 1 + scan)";

    /** 장애 중 n 건을 한 번 처리할 때의 쓰기 시도: chunk 마다 chunk 쓰기 1번(첫 건에서 실패) + scan 으로 건마다 1번 */
    static long failedWrites(int n) {
        long writes = 0;
        for (int left = n; left > 0; left -= CHUNK_SIZE) writes += 1 + Math.min(CHUNK_SIZE, left);
        return writes;
    }

    static LettuceConnectionFactory factory;
    static RedisTemplate<String, String> redis;
    CouponIssueRetryQueue retryQueue;

    @BeforeAll
    static void connect() {
        factory = IsolatedRedis.newFactory(); // DB 15: 캐시된 Spring 컨텍스트의 스케줄러와 분리
        try {
            RedisConnection c = factory.getConnection();
            c.ping();
            c.close();
        } catch (Exception e) {
            factory.destroy();
            assumeTrue(false, "localhost:6379 Redis 가 없어 skip 합니다.");
        }
        redis = new RedisTemplate<>();
        redis.setConnectionFactory(factory);
        StringRedisSerializer s = new StringRedisSerializer();
        redis.setKeySerializer(s);
        redis.setValueSerializer(s);
        redis.setHashKeySerializer(s);
        redis.setHashValueSerializer(s);
        redis.afterPropertiesSet();
    }

    /** outage(분) → [핫 루프, 지연 큐] */
    private static final Map<Long, Result[]> REPORT = new ConcurrentHashMap<>();

    @AfterAll
    static void disconnect() {
        if (factory != null) factory.destroy();
        writeReport();
    }

    private static void writeReport() {
        if (REPORT.isEmpty()) return;
        StringBuilder md = new StringBuilder("# 핫 루프 vs Redis 지연 큐 개선 결과\n\n")
                .append(ReportFiles.generatedAt()).append("\n\n")
                .append("**목적**: DB 장애 중 실패한 발급 요청을 다시 처리할 때, 원래 발급 큐에 바로 다시 넣는 방식(핫 루프, 개선 전)과 "
                        + "Redis 지연 큐로 백오프하는 방식(개선 후)이 장애 중인 DB 에 주는 부하와 회복 후 처리 시간을 비교한다.\n\n")
                .append("## 조건\n\n")
                .append("- 실패 데이터: ").append(ITEMS).append("건 (`1:1` ~ `100:1`). t=0 에 모두 발급 큐에 있고, 같은 순간 DB 장애가 시작된다\n")
                .append("- DB 장애 시간: 10분 · 40분 두 경우\n")
                .append("- 발급 스케줄러: 1초마다 발급 큐를 보고, 건이 있으면 배치 1회 실행으로 센다 (운영 `CouponRequestJobScheduler` 와 같은 주기)\n")
                .append("- 핫 루프(개선 전): 실패한 건을 즉시 원래 발급 큐에 `RPUSH` 한다\n")
                .append("- 지연 큐(개선 후): 실패한 건을 `scheduleRetry` 로 지연 큐에 넣고, 10초마다 `moveDueToRequestQueue` 로 만료된 건을 발급 큐로 옮긴다 "
                        + "(`BASE_BACKOFF` 1분 · `MAX_RETRY` 5)\n")
                .append("- 측정 방식: 가상 시계 시뮬레이션. Redis 와 Lua 스크립트(`retry_schedule.lua` / `retry_move_due.lua`)는 실제 것을 쓰고, 시각만 가상 시계로 넘긴다\n")
                .append("- DB 쓰기는 모델: 장애 중에는 chunk(10건)마다 chunk 쓰기 1번(첫 건에서 실패) + scan 10번 = 11번 후 실패, 회복 후에는 1번에 성공으로 계산한다 "
                        + "(Step retry 없음). 실제 SQL 실행 수를 잰 값이 아니다. 실제로는 핫 루프가 1초마다 배치를 새로 띄우지 않고 Job 하나가 계속 다시 읽으며, "
                        + "DB 장애 중에는 커넥션 획득 단계에서 실패하거나(Hikari `connectionTimeout`) "
                        + "스케줄러의 사전 count 쿼리가 실패해 Job 이 아예 뜨지 않을 수 있다. 따라서 절대값이 아니라 두 방식의 상대 비교로만 본다\n")
                .append("- 관찰 범위: 장애 종료 후 40분까지\n\n")
                .append("## 지표 정의\n\n")
                .append("- ").append(WRITE_METRIC).append(": 장애 시간 동안 배치 실행마다 `chunk 수 × (1 + 10)` 을 더한 값 (실측 아님). 실측은 `real-db-outage.md`\n")
                .append("- 배치 실행: 발급 큐에 건이 있어서 배치를 띄운 횟수\n")
                .append("- 저장 · DEAD: 관찰 범위 안에 저장된 건수 · DEAD 리스트로 간 건수\n")
                .append("- 회복 후 처리 완료까지: 장애가 끝난 시각부터 마지막 건이 저장된 시각까지\n\n");

        REPORT.keySet().stream().sorted().forEach(outageMin -> {
            Result hot = REPORT.get(outageMin)[0];
            Result delay = REPORT.get(outageMin)[1];
            if (hot == null || delay == null) return;

            TextTable t = new TextTable("지표", "핫 루프 (개선 전)", "지연 큐 (개선 후)");
            t.row(WRITE_METRIC,fmt(hot.writesDuringOutage()), fmt(delay.writesDuringOutage()));
            t.row("배치 실행", fmt(hot.batchRuns()), fmt(delay.batchRuns()));
            t.row("저장", fmt(hot.saved()), fmt(delay.saved()));
            t.row("DEAD (수동 처리 필요)", fmt(hot.dead()), fmt(delay.dead()));
            t.row("회복 후 처리 완료까지", recovery(hot), recovery(delay));

            md.append("## DB 장애 ").append(outageMin).append("분\n\n**측정 결과**\n\n").append(t.render()).append('\n');

            // 표 아래: 핫 루프 → 지연 큐 로 바뀐 지표를 한 줄씩
            md.append("**개선 결과** (핫 루프 → 지연 큐)\n\n");
            md.append(String.format("- %s: %s회 → %s회 (%s%s)%n", WRITE_METRIC,
                    fmt(hot.writesDuringOutage()), fmt(delay.writesDuringOutage()),
                    ReportFiles.delta(hot.writesDuringOutage(), delay.writesDuringOutage(), "회"),
                    ratio(hot.writesDuringOutage(), delay.writesDuringOutage())));
            md.append(String.format("- 배치 실행: %s회 → %s회 (%s)%n",
                    fmt(hot.batchRuns()), fmt(delay.batchRuns()),
                    ReportFiles.delta(hot.batchRuns(), delay.batchRuns(), "회")));
            if (hot.saved() != delay.saved()) {
                md.append(String.format("- 저장: %s건 → %s건 (%s)%n", fmt(hot.saved()), fmt(delay.saved()),
                        ReportFiles.delta(hot.saved(), delay.saved(), "건")));
            }
            if (hot.dead() != delay.dead()) {
                md.append(String.format("- DEAD: %s건 → %s건 (%s) · 사람이 발급 큐에 다시 넣어야 함%n",
                        fmt(hot.dead()), fmt(delay.dead()), ReportFiles.delta(hot.dead(), delay.dead(), "건")));
            }
            if (hot.saved() > 0 && delay.saved() > 0) {
                md.append(String.format("- 회복 후 처리 완료까지: %d초 → %d초 (%s) · 장애 중 부하를 줄인 대가%n",
                        hot.recoveryDelaySec(), delay.recoveryDelaySec(),
                        ReportFiles.delta(hot.recoveryDelaySec(), delay.recoveryDelaySec(), "초")));
            } else if (delay.saved() == 0) {
                md.append("- 회복 후 처리: 지연 큐는 최대 재시도(31분)를 넘겨 자동 처리되지 않음\n");
            }
            md.append('\n');

            // 해석: 측정값이 왜 그렇게 나왔는지
            long outageSec = outageMin * 60;
            List<Long> delayTries = new ArrayList<>();
            for (long m : new long[]{0, 1, 3, 7, 15, 31}) if (m < outageMin) delayTries.add(m);
            md.append("**해석**\n\n");
            md.append(String.format("- 핫 루프: 장애 %,d초 동안 1초마다 %d건(chunk %d개)을 꺼내 chunk 마다 11번씩 썼다 → %,d초 × %,d회 = %s회. "
                            + "배치 %s회는 장애 중 %,d회 + 회복 직후 성공한 1회다.%n",
                    outageSec, ITEMS, ITEMS / CHUNK_SIZE, outageSec, failedWrites(ITEMS),
                    fmt(hot.writesDuringOutage()), fmt(hot.batchRuns()), outageSec));
            md.append(String.format("- 지연 큐: 장애 중에는 %s분에만 시도했다(%d번 × %,d회 = %s회). 그 사이에는 발급 큐가 비어 있어 배치를 띄우지 않았다.%n",
                    delayTries.stream().map(String::valueOf).collect(java.util.stream.Collectors.joining(" · ")),
                    delayTries.size(), failedWrites(ITEMS), fmt(delay.writesDuringOutage())));
            md.append("- 실측(`real-db-outage.md` B, 쓰기 거부 90초)에서는 핫 루프 4,241~6,042회(실행마다 다름) · 지연 큐 220회였다. "
                    + "핫 루프는 Job 하나가 90초 내내 끝나지 않아 초당 약 47~67회로, 이 모델의 초당 110회보다 적다.\n");
            if (delay.saved() > 0) {
                md.append(String.format("- 지연 큐는 장애가 끝난 뒤 다음 예정 시각에야 다시 시도해, 회복 후 %d초 뒤에 처리를 마쳤다. "
                        + "장애 중 쓰기를 %s로 줄인 대가다.%n", delay.recoveryDelaySec(),
                        ratio(hot.writesDuringOutage(), delay.writesDuringOutage()).replace(", ", "")));
            } else {
                md.append(String.format("- 지연 큐는 31분에 6번째로 실패해 %d건을 DEAD 로 보냈다. 유실은 아니지만 자동으로 다시 처리되지 않으므로, "
                        + "사람이 DEAD 리스트를 발급 큐에 다시 넣어야 한다. 핫 루프는 장애 내내 쓰기를 계속한 덕분에 회복 즉시 모두 저장했다.%n", delay.dead()));
                md.append("- 31분보다 긴 장애에도 자동으로 버티게 하려면 `MAX_RETRY` 를 늘리거나 백오프 간격에 상한(예: 최대 10분)을 둔다. "
                        + "그래도 장애 중 쓰기는 몇 분에 한 번 수준으로 유지된다.\n");
            }
            md.append('\n');
        });

        var file = ReportFiles.save(ReportFiles.SKIP_RETRY_DIR, "hot-loop-vs-delay-queue.md", md.toString());
        log.info("\n{}\n리포트 저장: {}", md, file);
    }

    private static String fmt(long v) { return String.format("%,d", v); }

    private static String ratio(long before, long after) {
        return after == 0 ? "" : String.format(", 1/%,d", before / after);
    }

    private static String recovery(Result r) {
        return r.saved() == 0 ? "자동 처리 안 됨" : r.recoveryDelaySec() + "초";
    }

    private static void record(Result hot, Result delay) {
        REPORT.put(hot.outageMin(), new Result[]{hot, delay});
    }

    @BeforeEach
    @AfterEach
    void clean() {
        redis.delete(List.of(
                RedisKey.COUPON_REQUEST_QUEUE_KEY,
                RedisKey.COUPON_ISSUE_RETRY_ZSET_KEY,
                RedisKey.COUPON_ISSUE_RETRY_COUNT_KEY,
                RedisKey.COUPON_ISSUE_DEAD_KEY));
        retryQueue = new CouponIssueRetryQueue(redis);
        retryQueue.initScripts();
    }

    enum Method { HOT_LOOP, DELAY_QUEUE }

    record Result(Method method, long outageMin, long writesDuringOutage, long totalWrites, long batchRuns,
                  long saved, long dead, long lastSuccessSec, long recoveryDelaySec) {
        String line() {
            return String.format("[%s] 장애 %d분 | 장애 중 DB 쓰기 시도(모델) %,d회 | 전체 쓰기 시도(모델) %,d회 | 배치 실행 %,d회 | 저장 %d | DEAD %d | 회복 후 처리 완료까지 %s",
                    method == Method.HOT_LOOP ? "핫 루프" : "지연 큐", outageMin, writesDuringOutage, totalWrites,
                    batchRuns, saved, dead, saved == 0 ? "-" : recoveryDelaySec + "초");
        }
    }

    /**
     * t=0 에 발급 요청 ITEMS 건이 발급 큐에 있고, 그 순간 DB 장애가 시작된다.
     */
    private Result simulate(Method method, Duration outage) {
        List<String> requests = new ArrayList<>();
        for (int u = 1; u <= ITEMS; u++) requests.add(u + ":1");
        redis.opsForList().rightPushAll(RedisKey.COUPON_REQUEST_QUEUE_KEY, requests);

        long outageEndSec = outage.toSeconds();
        long horizonSec = outageEndSec + Duration.ofMinutes(40).toSeconds();

        long writesDuringOutage = 0, totalWrites = 0, batchRuns = 0, saved = 0, lastSuccessSec = -1;

        for (long t = 0; t <= horizonSec; t += ISSUE_TICK_SEC) {
            long now = BASE_EPOCH + t * 1000;

            // 지연 큐 → 발급 큐 이동 (방법 B 만, 10초마다)
            if (method == Method.DELAY_QUEUE && t % MOVE_TICK_SEC == 0) {
                retryQueue.moveDueToRequestQueue(now, 500);
            }

            // 발급 스케줄러: 큐에 건이 있으면 배치 실행
            List<String> batch = redis.opsForList().range(RedisKey.COUPON_REQUEST_QUEUE_KEY, 0, -1);
            if (batch == null || batch.isEmpty()) {
                if (saved == ITEMS) break;
                if (method == Method.DELAY_QUEUE && zsetSize() == 0) break; // 모두 DEAD
                continue;
            }
            redis.delete(RedisKey.COUPON_REQUEST_QUEUE_KEY);
            batchRuns++;

            boolean dbDown = t < outageEndSec;
            List<String> failed = new ArrayList<>();
            if (dbDown) {
                long writes = failedWrites(batch.size());
                writesDuringOutage += writes;
                totalWrites += writes;
            }
            for (String member : batch) {
                if (dbDown) {
                    failed.add(member);
                } else {
                    totalWrites += 1;
                    saved++;
                    lastSuccessSec = t;
                }
            }

            if (!failed.isEmpty()) {
                if (method == Method.HOT_LOOP) {
                    redis.opsForList().rightPushAll(RedisKey.COUPON_REQUEST_QUEUE_KEY, failed); // 바로 다시 넣음
                } else {
                    for (String m : failed) retryQueue.scheduleRetry(m, now);                 // 지연 큐
                }
            }
        }

        Long deadSize = redis.opsForList().size(RedisKey.COUPON_ISSUE_DEAD_KEY);
        long dead = deadSize == null ? 0 : deadSize;
        return new Result(method, outage.toMinutes(), writesDuringOutage, totalWrites, batchRuns, saved, dead,
                lastSuccessSec, lastSuccessSec < 0 ? -1 : lastSuccessSec - outageEndSec);
    }

    private long zsetSize() {
        Long n = redis.opsForZSet().size(RedisKey.COUPON_ISSUE_RETRY_ZSET_KEY);
        return n == null ? 0 : n;
    }

    @Test
    @DisplayName("DB 장애 10분 · 실패 100건 (모델): 핫 루프는 장애 중 쓰기 66,000회, 지연 큐는 440회 (대신 회복 감지 5분 늦음)")
    void outage10Minutes() {
        Result hot = simulate(Method.HOT_LOOP, Duration.ofMinutes(10));
        clean();
        Result delay = simulate(Method.DELAY_QUEUE, Duration.ofMinutes(10));
        log.info(hot.line());
        log.info(delay.line());
        record(hot, delay);

        // 핫 루프: 1초마다 chunk 10개 × 11번, 600초 동안
        assertThat(failedWrites(ITEMS)).isEqualTo(110);
        assertThat(hot.writesDuringOutage()).isEqualTo(600L * failedWrites(ITEMS));
        assertThat(hot.batchRuns()).isEqualTo(601);
        assertThat(hot.saved()).isEqualTo(ITEMS);
        assertThat(hot.recoveryDelaySec()).isZero();

        // 지연 큐: 0 · 1 · 3 · 7분에만 시도 (4번 × 110) → 15분에 성공
        assertThat(delay.writesDuringOutage()).isEqualTo(4L * failedWrites(ITEMS));
        assertThat(delay.batchRuns()).isEqualTo(5);
        assertThat(delay.saved()).isEqualTo(ITEMS);
        assertThat(delay.dead()).isZero();
        assertThat(delay.recoveryDelaySec()).isEqualTo(Duration.ofMinutes(5).toSeconds());

        assertThat(hot.writesDuringOutage() / delay.writesDuringOutage()).isEqualTo(150);
    }

    @Test
    @DisplayName("DB 장애 40분 · 실패 100건 (모델): 핫 루프는 쓰기 264,000회 후 복구, 지연 큐는 31분에 DEAD (사람이 다시 넣어야 함)")
    void outage40Minutes() {
        Result hot = simulate(Method.HOT_LOOP, Duration.ofMinutes(40));
        clean();
        Result delay = simulate(Method.DELAY_QUEUE, Duration.ofMinutes(40));
        log.info(hot.line());
        log.info(delay.line());
        record(hot, delay);

        assertThat(hot.writesDuringOutage()).isEqualTo(2_400L * failedWrites(ITEMS));
        assertThat(hot.saved()).isEqualTo(ITEMS);
        assertThat(hot.recoveryDelaySec()).isZero();

        // 지연 큐: 0 · 1 · 3 · 7 · 15 · 31분에 실패 → 6번째 실패에서 DEAD
        assertThat(delay.writesDuringOutage()).isEqualTo(6L * failedWrites(ITEMS));
        assertThat(delay.batchRuns()).isEqualTo(6);
        assertThat(delay.saved()).isZero();
        assertThat(delay.dead()).isEqualTo(ITEMS);
    }
}

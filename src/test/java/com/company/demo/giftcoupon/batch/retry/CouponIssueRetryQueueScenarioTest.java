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
import org.springframework.scheduling.concurrent.ThreadPoolTaskScheduler;

import java.time.Duration;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

/**
 * 테스트 4, 5. Redis 지연 큐 (retry_schedule.lua / retry_move_due.lua).
 *
 * 사전 조건: localhost:6379 Redis. 없으면 skip 된다.
 * "Application" 은 각자 독립된 Redis 연결(LettuceConnectionFactory)과 CouponIssueRetryQueue 를 가진 인스턴스로 흉내 낸다.
 */
@Slf4j
@DisplayName("테스트 4·5. Redis 지연 큐 동시 처리 · 백오프 · 장애 복구")
class CouponIssueRetryQueueScenarioTest {

    private static final String HOST = "localhost";
    private static final int PORT = 6379;
    private static final long MIN = Duration.ofMinutes(1).toMillis();

    /** 독립된 Redis 연결을 가진 "Application" 하나 */
    record App(LettuceConnectionFactory factory, RedisTemplate<String, String> template, CouponIssueRetryQueue queue) {
        void close() { factory.destroy(); }
    }

    static App newApp() {
        LettuceConnectionFactory factory = IsolatedRedis.newFactory(); // DB 15: 캐시된 Spring 컨텍스트의 스케줄러와 분리
        RedisTemplate<String, String> template = new RedisTemplate<>();
        template.setConnectionFactory(factory);
        StringRedisSerializer s = new StringRedisSerializer();
        template.setKeySerializer(s);
        template.setValueSerializer(s);
        template.setHashKeySerializer(s);
        template.setHashValueSerializer(s);
        template.afterPropertiesSet();
        CouponIssueRetryQueue queue = new CouponIssueRetryQueue(template);
        queue.initScripts();
        return new App(factory, template, queue);
    }

    static App admin; // 데이터 준비/검증용 연결

    @BeforeAll
    static void connect() {
        LettuceConnectionFactory probe = IsolatedRedis.newFactory();
        try {
            RedisConnection conn = probe.getConnection();
            conn.ping();
            conn.close();
        } catch (Exception e) {
            assumeTrue(false, HOST + ":" + PORT + " Redis 가 없어 skip 합니다.");
        } finally {
            probe.destroy();
        }
        admin = newApp();
    }

    // ───────────────────────────── 지표 리포트 ─────────────────────────────

    private static final List<String[]> ROWS_4 = new CopyOnWriteArrayList<>();
    private static final List<String[]> ROWS_5A = new CopyOnWriteArrayList<>();
    private static final List<String[]> ROWS_5B = new CopyOnWriteArrayList<>();
    private static final AtomicInteger REPETITION = new AtomicInteger();

    private static String verdict(boolean ok) { return ok ? "통과" : "실패"; }

    /** 5-B 단계마다 지연 큐 · 발급 큐 · 발급 큐 고유 건수를 "측정 / 기대" 로 기록한다 */
    private void recordStage5B(String stage, long expectZset, long expectQueue, long expectUnique) {
        List<String> queue = requestQueue();
        long zset = zsetSize();
        long unique = new HashSet<>(queue).size();
        ROWS_5B.add(new String[]{stage,
                zset + " / " + expectZset,
                queue.size() + " / " + expectQueue,
                unique + " / " + expectUnique,
                verdict(zset == expectZset && queue.size() == expectQueue && unique == expectUnique)});
    }

    private static long passCount(List<String[]> rows) {
        return rows.stream().filter(r -> "통과".equals(r[r.length - 1])).count();
    }

    @AfterAll
    static void disconnect() {
        if (admin != null) admin.close();
        writeReport();
    }

    private static void writeReport() {
        if (ROWS_4.isEmpty() && ROWS_5A.isEmpty() && ROWS_5B.isEmpty()) return;
        StringBuilder md = new StringBuilder("# 테스트 4·5. Redis 지연 큐 결과\n\n")
                .append(ReportFiles.generatedAt()).append("\n\n")
                .append("## 공통 조건\n\n")
                .append("- 환경: Redis localhost:6379 1대. Spring 컨텍스트 없이 `CouponIssueRetryQueue` 와 실제 Lua 스크립트"
                        + "(`retry_schedule.lua`, `retry_move_due.lua`)를 직접 실행\n")
                .append("- 사용하는 키: 지연 큐 `coupon:issue:retry`(ZSET, score = 다시 처리할 시각), 실패 횟수 `coupon:issue:retry:count`(HASH), "
                        + "DEAD `coupon:issue:dead`(LIST), 발급 큐 `coupon:request:queue`(LIST)\n")
                .append("- 운영 설정: `BASE_BACKOFF` 1분 · `MAX_RETRY` 5 · 이동 스케줄러 10초 주기 · 한 번에 최대 500건 이동\n")
                .append("- 매 테스트 전후로 위 4개 키를 지운다\n\n");

        if (!ROWS_4.isEmpty()) {
            TextTable t = new TextTable("반복", "Application 별 이동", "전체 이동", "발급 큐 적재", "고유 건수", "지연 큐 잔여", "판정");
            ROWS_4.forEach(t::row);
            long pass = passCount(ROWS_4);
            md.append("## 4. Redis 지연 큐 다중 Application 동시 처리\n\n")
              .append("**목적**: 여러 Application 의 이동 스케줄러가 동시에 실행돼도, Lua 의 원자성 덕분에 같은 재시도 데이터를 중복으로 옮기지 않는지 검증한다.\n\n")
              .append("**조건**\n\n")
              .append("- 지연 큐 데이터: 100건 (`1:1` ~ `100:1`). 1시간 전에 1회 실패한 것으로 등록해 score 가 59분 전 → 모두 만료 상태\n")
              .append("- Application: 3개. 각자 독립된 Redis 연결(`LettuceConnectionFactory`), `RedisTemplate`, `CouponIssueRetryQueue` 를 가진다\n")
              .append("- Redis: 1대 공유\n")
              .append("- 실행: `CountDownLatch` 로 3개를 동시에 출발시키고, 각자 `moveDueToRequestQueue(limit 500)` 을 1번 호출\n")
              .append("- 반복: 5회 (`@RepeatedTest`), 매 회 Redis 키를 지우고 데이터를 다시 넣는다\n")
              .append("- 기대: 전체 이동 100건 · 발급 큐 적재 100건 · 중복 적재 0건(고유 100건) · 지연 큐 잔여 0건\n\n")
              .append("**측정 결과**\n\n").append(t.render()).append('\n')
              .append("**개선 결과**\n\n")
              .append(String.format("- %d회 반복 중 %d회 통과%n", ROWS_4.size(), pass));
            if (pass == ROWS_4.size()) {
                md.append("- 매 회 3개 Application 이 옮긴 건수의 합이 정확히 100건이고, 발급 큐의 100건이 모두 서로 다르다 → 중복 적재 0건\n")
                  .append("- 매 회 지연 큐 잔여 0건 → 만료된 데이터가 빠짐없이 옮겨졌다\n");
            }
            md.append("\n**해석**\n\n")
              .append("- 이동 건수가 `[100, 0, 0]` 처럼 한 Application 에 몰리는 것은 정상이다. Redis 는 Lua 스크립트를 한 번에 하나씩 끝까지 실행한다. "
                      + "먼저 실행된 스크립트가 조회(`ZRANGEBYSCORE`) · 삭제(`ZREM`) · 적재(`RPUSH`)를 한 번에 끝내 100건을 모두 옮기고(limit 500 > 100), "
                      + "뒤에 실행된 스크립트는 빈 지연 큐를 본다.\n")
              .append("- 조회와 삭제를 별도 명령으로 나눴다면, 두 Application 이 같은 건을 동시에 조회한 뒤 둘 다 발급 큐에 넣을 수 있다. 이 테스트는 그런 경우가 없음을 확인한다.\n")
              .append("- 이 테스트는 각 Application 이 1번씩 동시에 호출하는 경우를 본다. 스케줄러가 10초마다 계속 도는 상황은 같은 스크립트를 여러 번 부르는 것과 같다.\n\n");
        }
        if (!ROWS_5A.isEmpty()) {
            TextTable t = new TextTable("실패 횟수", "기대 재시도 시점", "측정 재시도 시점", "판정");
            ROWS_5A.forEach(t::row);
            long pass = passCount(ROWS_5A);
            md.append("## 5-A. 지수 백오프\n\n")
              .append("**목적**: DB 장애가 계속될 때 무한 재시도하지 않고, 지수 백오프와 최대 재시도 정책이 정상 동작하는지 검증한다.\n\n")
              .append("**조건**\n\n")
              .append("- 실패 데이터: 1건 (`1:1`)\n")
              .append("- `BASE_BACKOFF` 1분 · `MAX_RETRY` 5 → n번째 실패 후 대기 = 1분 × 2^(n-1)\n")
              .append("- 시계: 가상 시계 (epoch ms 를 직접 넘김). 이동 스케줄러는 10초마다 `moveDueToRequestQueue(now)` 를 호출한다고 보고, 10초씩 시각을 넘기며 처음 옮겨지는 시점을 찾는다\n")
              .append("- 옮겨진 뒤에는 배치가 꺼냈지만 DB 장애로 또 실패했다고 보고, 발급 큐에서 꺼낸 뒤 그 시각에 다시 `scheduleRetry` 한다\n")
              .append("- 검증: 매번 실패 횟수 · score(예정 시각) · 실제 이동 시점 · 예정보다 일찍 옮겨지지 않음. 6번째 실패 후 DEAD 리스트 · 지연 큐/횟수 삭제 · 하루 뒤에도 이동 0건\n\n")
              .append("**측정 결과**\n\n").append(t.render()).append('\n')
              .append("**개선 결과**\n\n")
              .append(String.format("- %d개 단계 중 %d개 통과%n", ROWS_5A.size(), pass));
            if (pass == ROWS_5A.size()) {
                md.append("- 재시도 간격이 실패할 때마다 2배로 늘었다: 1 → 2 → 4 → 8 → 16분. 10초 주기 스케줄러로도 예정 시각보다 일찍 옮겨진 적이 없다\n")
                  .append("- 6번째 실패에서 DEAD 리스트로 이동했고, 지연 큐와 횟수 HASH 에서 지워져 더 이상 재시도하지 않는다\n");
            }
            md.append("\n**해석**\n\n")
              .append("- 첫 실패부터 DEAD 까지 시도 6번, 31분(1+2+4+8+16)이다. 배치가 이 건을 다시 처리하는 것은 6번뿐이고(처리마다 retry 로 쓰기 최대 3번), 그 사이에는 발급 큐로 돌아오지 않아 장애 중인 DB 를 거의 건드리지 않는다.\n")
              .append("- 대기 시간이 모두 10초의 배수라, 10초 주기 스케줄러가 예정 시각에 정확히 옮겼다. 실제 운영에서는 예정 시각 후 최대 10초 안에 옮겨진다.\n")
              .append("- 31분보다 긴 장애에서는 DEAD 로 빠져 사람이 다시 넣어야 한다. 더 버티게 하려면 `MAX_RETRY` 를 늘리거나 백오프에 상한을 둔다.\n\n");
        }
        if (!ROWS_5B.isEmpty()) {
            TextTable t = new TextTable("단계", "지연 큐", "발급 큐", "발급 큐 고유", "판정");
            ROWS_5B.forEach(t::row);
            long pass = passCount(ROWS_5B);
            md.append("## 5-B. 스케줄러 장애 후 재처리\n\n")
              .append("**목적**: 이동 스케줄러가 멈춰도 Redis 에 보관된 재시도 요청이 사라지지 않고, 재시작 후 다시 처리되는지 검증한다.\n\n")
              .append("**조건**\n\n")
              .append("- 지연 큐 데이터: 10건 (`1:1` ~ `10:1`). 실제 시계 기준 약 1.5초 뒤에 만료되도록 등록\n")
              .append("- 스케줄러: 실제 `CouponIssueRetryScheduler.moveDueRequests()` 를 `ThreadPoolTaskScheduler` 로 실행 (테스트 시간을 줄이려고 10초 대신 100ms 주기)\n")
              .append("- 장애 상황: 스케줄러 A 를 300ms 돌린 뒤 만료 전에 중지하고, 만료 시각 + 1초까지 기다림\n")
              .append("- 복구: 새 Redis 연결과 새 스케줄러 인스턴스 B 를 시작 (재시작한 Application 을 흉내). 발급 큐가 10건이 될 때까지 최대 5초 기다린 뒤 500ms 더 돌림\n")
              .append("- Redis: 계속 정상\n\n")
              .append("**측정 결과** (각 칸은 `측정 / 기대` 건수)\n\n").append(t.render()).append('\n')
              .append("**개선 결과**\n\n")
              .append(String.format("- %d개 단계 중 %d개 통과%n", ROWS_5B.size(), pass));
            if (pass == ROWS_5B.size()) {
                md.append("- 스케줄러가 멈춘 동안 만료 시각이 지나도 재시도 요청 10건이 지연 큐에 그대로 남았다 (유실 0건)\n")
                  .append("- 재시작한 새 인스턴스가 만료된 10건을 모두 발급 큐로 옮겼고, 몇 주기 더 돌아도 다시 옮기지 않았다 (중복 이동 0건 · 잔여 0건)\n");
            }
            md.append("\n**해석**\n\n")
              .append("- 재시도 상태는 모두 Redis 에 있고 스케줄러는 상태를 갖지 않는다. 그래서 어느 인스턴스가 언제 다시 떠도 이어서 처리한다.\n")
              .append("- 옮긴 건은 같은 스크립트 안에서 지연 큐에서 지워지므로, 재시작 후 여러 주기가 돌아도 두 번 옮기지 않는다.\n")
              .append("- Redis 자체가 재시작되면 지연 큐가 사라질 수 있다. 운영 Redis 의 영속성(AOF/RDB) 설정이 필요하다. 이 테스트는 그 경우를 다루지 않는다.\n\n");
        }

        var file = ReportFiles.save(ReportFiles.SKIP_RETRY_DIR, "4-5-delay-queue.md", md.toString());
        log.info("\n{}\n리포트 저장: {}", md, file);
    }

    @BeforeEach
    @AfterEach
    void clean() {
        admin.template().delete(List.of(
                RedisKey.COUPON_ISSUE_RETRY_ZSET_KEY,
                RedisKey.COUPON_ISSUE_RETRY_COUNT_KEY,
                RedisKey.COUPON_ISSUE_DEAD_KEY,
                RedisKey.COUPON_REQUEST_QUEUE_KEY));
    }

    private long zsetSize() {
        Long n = admin.template().opsForZSet().size(RedisKey.COUPON_ISSUE_RETRY_ZSET_KEY);
        return n == null ? 0 : n;
    }

    private List<String> requestQueue() {
        List<String> values = admin.template().opsForList().range(RedisKey.COUPON_REQUEST_QUEUE_KEY, 0, -1);
        return values == null ? List.of() : values;
    }

    private Double scoreOf(String member) {
        return admin.template().opsForZSet().score(RedisKey.COUPON_ISSUE_RETRY_ZSET_KEY, member);
    }

    // ─────────────────────────────────────────────────────────────────────────────
    // 4. 다중 Application 동시 처리
    // ─────────────────────────────────────────────────────────────────────────────

    @RepeatedTest(value = 5, name = "{displayName} ({currentRepetition}/{totalRepetitions})")
    @DisplayName("4. Application 3개가 동시에 이동 → 전체 100건 · 발급 큐 100건 · 중복 적재 0건 · 지연 큐 잔여 0건")
    void multipleApplications_moveEachItemOnce() throws Exception {
        // given: 이미 만료된 재시도 데이터 100건 (1시간 전에 실패 → 1분 뒤 예정이었으므로 지금은 만료)
        long past = System.currentTimeMillis() - Duration.ofHours(1).toMillis();
        for (int u = 1; u <= 100; u++) {
            admin.queue().scheduleRetry(u + ":1", past);
        }
        assertThat(zsetSize()).isEqualTo(100);

        List<App> apps = List.of(newApp(), newApp(), newApp());
        ExecutorService pool = Executors.newFixedThreadPool(apps.size());
        CountDownLatch ready = new CountDownLatch(apps.size());
        CountDownLatch start = new CountDownLatch(1);
        try {
            // when: 3개 Application 의 스케줄러가 동시에 시작 (Application 당 이동 제한 500건)
            List<Future<Long>> results = new ArrayList<>();
            for (App app : apps) {
                results.add(pool.submit(() -> {
                    ready.countDown();
                    start.await();
                    return app.queue().moveDueToRequestQueue(500);
                }));
            }
            ready.await(5, TimeUnit.SECONDS);
            start.countDown();

            List<Long> movedPerApp = new ArrayList<>();
            for (Future<Long> f : results) movedPerApp.add(f.get(10, TimeUnit.SECONDS));
            long totalMoved = movedPerApp.stream().mapToLong(Long::longValue).sum();

            // then
            List<String> queue = requestQueue();
            int unique = new HashSet<>(queue).size();
            long residual = zsetSize();
            ROWS_4.add(new String[]{
                    REPETITION.incrementAndGet() + "회차", movedPerApp.toString(), String.valueOf(totalMoved),
                    String.valueOf(queue.size()), String.valueOf(unique), String.valueOf(residual),
                    verdict(totalMoved == 100 && queue.size() == 100 && unique == 100 && residual == 0)});
            assertThat(totalMoved).isEqualTo(100);                 // 전체 이동 건수 100건
            assertThat(queue).hasSize(100);                        // 원래 발급 큐 적재 100건
            assertThat(new HashSet<>(queue)).hasSize(100);         // 중복 적재 0건
            assertThat(zsetSize()).isZero();                       // 지연 큐 잔여 0건

            log.info("[4] Application 별 이동 건수={}, 합계={}, 발급 큐={}, 고유={}",
                    movedPerApp, totalMoved, queue.size(), new HashSet<>(queue).size());
        } finally {
            pool.shutdownNow();
            apps.forEach(App::close);
        }
    }

    // ─────────────────────────────────────────────────────────────────────────────
    // 5-A. 지수 백오프
    // ─────────────────────────────────────────────────────────────────────────────

    @Test
    @DisplayName("5-A. 실패 1건: 10초 주기 스케줄러 기준 1·2·4·8·16분 뒤에 다시 이동, 6번째 실패에서 DEAD")
    void exponentialBackoff_thenDead() {
        String member = "1:1";
        long tick = Duration.ofSeconds(10).toMillis();  // 스케줄러 주기 10초
        long[] expectedDelayMin = {1, 2, 4, 8, 16};

        long failedAt = 1_000_000_000_000L;             // 가상 시계 (epoch ms)
        for (int n = 1; n <= CouponIssueRetryQueue.MAX_RETRY; n++) {
            // n번째 실패
            long attempt = admin.queue().scheduleRetry(member, failedAt);
            assertThat(attempt).isEqualTo(n);
            assertThat(scoreOf(member)).isEqualTo((double) (failedAt + expectedDelayMin[n - 1] * MIN));

            // 10초마다 스케줄러가 돈다고 보고, 처음으로 발급 큐로 옮겨지는 시각을 찾는다
            long now = failedAt;
            long moved = 0;
            while (moved == 0) {
                now += tick;
                moved = admin.queue().moveDueToRequestQueue(now, 500);
                assertThat(now - failedAt).as("%d번째 실패: 예정보다 늦게 이동하면 안 된다", n)
                        .isLessThanOrEqualTo(expectedDelayMin[n - 1] * MIN);
            }
            long actualDelay = now - failedAt;
            ROWS_5A.add(new String[]{n + "회", expectedDelayMin[n - 1] + "분 후",
                    (actualDelay % MIN == 0 ? actualDelay / MIN + "분" : actualDelay / 1000 + "초") + " 후",
                    verdict(actualDelay == expectedDelayMin[n - 1] * MIN)});
            assertThat(actualDelay).as("%d번째 실패 후 재시도까지 걸린 시간", n)
                    .isEqualTo(expectedDelayMin[n - 1] * MIN);
            assertThat(requestQueue()).containsExactly(member);
            log.info("[5-A] {}회 실패 → {}분 후 발급 큐로 이동", n, actualDelay / MIN);

            // 배치가 꺼내 처리했지만 DB 장애가 계속돼 또 실패했다고 가정
            admin.template().opsForList().leftPop(RedisKey.COUPON_REQUEST_QUEUE_KEY);
            failedAt = now;
        }

        // 6번째 실패 → DEAD
        long result = admin.queue().scheduleRetry(member, failedAt);
        List<String> deadList = admin.template().opsForList().range(RedisKey.COUPON_ISSUE_DEAD_KEY, 0, -1);
        boolean dead = result == -1L && deadList != null && deadList.contains(member) && scoreOf(member) == null;
        ROWS_5A.add(new String[]{"6회", "DEAD 이동", dead ? "DEAD 이동 (지연 큐·횟수에서 삭제)" : "DEAD 아님", verdict(dead)});
        assertThat(result).isEqualTo(-1L);
        assertThat(scoreOf(member)).isNull();
        assertThat(admin.template().opsForHash().get(RedisKey.COUPON_ISSUE_RETRY_COUNT_KEY, member)).isNull();
        assertThat(admin.template().opsForList().range(RedisKey.COUPON_ISSUE_DEAD_KEY, 0, -1)).containsExactly(member);
        assertThat(admin.queue().moveDueToRequestQueue(failedAt + Duration.ofDays(1).toMillis(), 500)).isZero();
        log.info("[5-A] 6회 실패 → DEAD 이동, 더 이상 재시도하지 않음");
    }

    // ─────────────────────────────────────────────────────────────────────────────
    // 5-B. 스케줄러 장애 후 재처리
    // ─────────────────────────────────────────────────────────────────────────────

    private static ThreadPoolTaskScheduler startScheduler(CouponIssueRetryScheduler retryScheduler) {
        ThreadPoolTaskScheduler ts = new ThreadPoolTaskScheduler();
        ts.setPoolSize(1);
        ts.initialize();
        // 운영은 10초 fixedDelay. 테스트 시간을 줄이려고 100ms 로 돌린다
        ts.scheduleWithFixedDelay(retryScheduler::moveDueRequests, Duration.ofMillis(100));
        return ts;
    }

    @Test
    @DisplayName("5-B. 스케줄러 중지 중 지연 큐 10건 유지 → 재시작 후 만료된 10건 이동 · 중복 이동 0건")
    void schedulerStopped_thenRestarted_movesRetainedItems() throws Exception {
        // given: 약 1.5초 뒤에 만료되는 재시도 데이터 10건
        long dueAt = System.currentTimeMillis() + 1_500;
        long failedAt = dueAt - CouponIssueRetryQueue.BASE_BACKOFF.toMillis(); // 1번째 실패 → +1분 = dueAt
        for (int u = 1; u <= 10; u++) {
            admin.queue().scheduleRetry(u + ":1", failedAt);
        }

        // 스케줄러 가동 → 만료 전에 중지 (장애)
        App appBeforeCrash = newApp();
        ThreadPoolTaskScheduler running = startScheduler(new CouponIssueRetryScheduler(appBeforeCrash.queue()));
        Thread.sleep(300);
        running.shutdown();
        appBeforeCrash.close();
        recordStage5B("① 스케줄러 중지 (만료 전)", 10, 0, 0);
        assertThat(requestQueue()).isEmpty(); // 아직 만료 전이라 옮긴 게 없다

        // 스케줄러가 멈춘 동안 만료 시각이 지난다
        Thread.sleep(Math.max(0, dueAt - System.currentTimeMillis()) + 1_000);

        // then 1: 중지 중에도 지연 큐 데이터는 Redis 에 그대로 남아 있다
        recordStage5B("② 중지 중 만료 시각 경과", 10, 0, 0);
        assertThat(zsetSize()).isEqualTo(10);
        assertThat(requestQueue()).isEmpty();

        // when: 스케줄러 재시작 (새 Application 인스턴스)
        App appAfterRestart = newApp();
        ThreadPoolTaskScheduler restarted = startScheduler(new CouponIssueRetryScheduler(appAfterRestart.queue()));
        try {
            long deadline = System.currentTimeMillis() + 5_000;
            while (requestQueue().size() < 10 && System.currentTimeMillis() < deadline) {
                Thread.sleep(50);
            }
            Thread.sleep(500); // 몇 주기 더 돌아도 다시 옮기지 않는지 확인

            // then 2
            List<String> queue = requestQueue();
            recordStage5B("③ 스케줄러 재시작 후", 0, 10, 10);
            assertThat(queue).hasSize(10);                   // 발급 큐 적재 10건
            assertThat(new HashSet<>(queue)).hasSize(10);    // 중복 이동 0건
            assertThat(zsetSize()).isZero();                 // 만료된 데이터 모두 이동
            log.info("[5-B] 재시작 후 발급 큐={}, 고유={}, 지연 큐 잔여={}",
                    queue.size(), new HashSet<>(queue).size(), zsetSize());
        } finally {
            restarted.shutdown();
            appAfterRestart.close();
        }
    }
}

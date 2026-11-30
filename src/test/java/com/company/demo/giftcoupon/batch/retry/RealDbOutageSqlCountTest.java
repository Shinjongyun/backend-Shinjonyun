package com.company.demo.giftcoupon.batch.retry;

import com.company.demo.common.client.CustomKafkaProducer;
import com.company.demo.common.constant.RedisKey;
import com.company.demo.common.report.ReportFiles;
import com.company.demo.common.report.TextTable;
import com.company.demo.giftcoupon.batch.CouponIssuedWriter;
import com.company.demo.giftcoupon.batch.CouponRequestJobScheduler;
import com.company.demo.giftcoupon.batch.RedisCouponReader;
import com.google.firebase.FirebaseApp;
import com.google.firebase.messaging.FirebaseMessaging;
import lombok.extern.slf4j.Slf4j;
import net.ttddyy.dsproxy.ExecutionInfo;
import net.ttddyy.dsproxy.QueryInfo;
import net.ttddyy.dsproxy.listener.QueryExecutionListener;
import net.ttddyy.dsproxy.support.ProxyDataSourceBuilder;
import org.junit.jupiter.api.*;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;
import org.mockito.Mockito;
import org.springframework.batch.core.JobExecution;
import org.springframework.batch.core.launch.JobLauncher;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.beans.factory.config.BeanPostProcessor;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.context.TestConfiguration;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Import;
import org.springframework.data.redis.core.RedisTemplate;
import org.springframework.jdbc.datasource.DelegatingDataSource;
import org.springframework.mail.javamail.JavaMailSender;
import org.springframework.test.context.ActiveProfiles;
import org.springframework.test.context.TestPropertySource;
import org.springframework.test.context.bean.override.mockito.MockitoBean;
import org.springframework.test.context.bean.override.mockito.MockitoSpyBean;

import javax.sql.DataSource;
import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Duration;
import java.util.*;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;

import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assumptions.assumeTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.Mockito.doAnswer;

/**
 * 실제 MySQL 장애에서 핫 루프 vs Redis 지연 큐가 DB 에 보내는 SQL / 커넥션 시도를 실측한다.
 * ({@link HotLoopVsDelayQueueComparisonTest} 는 쓰기 수를 곱셈으로 계산한 모델이고, 이 테스트는 실측이다)
 *
 * <h3>무엇이 실제인가</h3>
 * <ul>
 *   <li>운영 {@code CouponRequestJobScheduler}(1초) · {@code couponIssueJob}(chunk 10, skip 30, Step retry 없음) ·
 *       {@code CouponIssueRetryScheduler}(10초) · Outbox 릴레이(10초)가 그대로 돈다.</li>
 *   <li>DataSource 를 감싸 커넥션 획득 시도/실패와, datasource-proxy 로 실제 실행된 SQL(성공/실패)을 센다.</li>
 *   <li>Hikari 는 기본값(connectionTimeout 30초) — 운영 설정에도 별도 값이 없다.</li>
 * </ul>
 *
 * <h3>시나리오</h3>
 * <ul>
 *   <li>A. 전체 장애: {@code docker stop coupon-test-mysql} → N초 → {@code docker start}</li>
 *   <li>B. 쓰기만 실패: DB 는 살아 있고 {@code coupons_coupon} INSERT 를 트리거(SIGNAL 45000)로 거부 → N초 → 트리거 삭제</li>
 * </ul>
 * 각 시나리오를 핫 루프(실패 건을 즉시 발급 큐에 RPUSH)와 지연 큐(현재 구조)로 한 번씩 돌린다.
 * 핫 루프는 {@code scheduleRetry} 를 spy 로 바꿔 만든다.
 *
 * <p>MySQL 컨테이너를 실제로 멈추고, 한 번에 수 분 걸리므로 기본으로는 돌지 않는다. 실행:
 * <pre>
 *   docker compose -f docker-compose.test.yml up -d --wait
 *   $env:REAL_DB_OUTAGE_TEST='true'; .\gradlew test --tests "*RealDbOutageSqlCountTest"
 * </pre>
 * 다른 테스트 클래스와 같이 돌리면, 캐시된 다른 컨텍스트의 스케줄러가 같은 Redis 큐를 가져갈 수 있으므로 단독으로 돌린다.
 * 장애 시간은 OUTAGE_SEC(기본 60) / WRITE_FAIL_SEC(기본 90) 환경 변수로 바꿀 수 있다.
 */
@Slf4j
@SpringBootTest
@ActiveProfiles("test")
@EnabledIfEnvironmentVariable(named = "REAL_DB_OUTAGE_TEST", matches = "true")
@TestPropertySource(properties = {
        "logging.level.org.apache.kafka=ERROR",
        "logging.level.org.springframework.kafka=ERROR",
        "logging.level.com.company.demo=WARN",
        "logging.level.com.zaxxer.hikari=WARN",
        "logging.level.org.springframework.batch=WARN",
        "logging.level.org.hibernate=ERROR"
})
@Import(RealDbOutageSqlCountTest.CountingConfig.class)
@TestMethodOrder(MethodOrderer.OrderAnnotation.class)
@DisplayName("실제 MySQL 장애: 핫 루프 vs 지연 큐 SQL·커넥션 실측 (docker stop / INSERT 거부 트리거)")
class RealDbOutageSqlCountTest {

    private static final int ITEMS = 100;
    private static final long PROMOTION_ID = 1L;
    private static final String CONTAINER = "coupon-test-mysql";
    private static final String TRIGGER = "trg_test_reject_coupon_insert";
    private static final Duration OUTAGE = Duration.ofSeconds(envLong("OUTAGE_SEC", 60));
    private static final Duration WRITE_FAIL = Duration.ofSeconds(envLong("WRITE_FAIL_SEC", 90));
    private static final Duration OBSERVE_CAP = Duration.ofMinutes(5); // 장애 종료 후 최대 관찰 시간
    // 모델(HotLoopVsDelayQueueComparisonTest)의 장애 중 1초당 쓰기 = 100건 → chunk 10개 × (chunk 쓰기 1 + scan 10)
    private static final long MODEL_WRITES_PER_SEC = HotLoopVsDelayQueueComparisonTest.failedWrites(ITEMS);

    static final DbCounter COUNTER = new DbCounter();

    @Autowired private CouponRequestJobScheduler scheduler;
    @Autowired private RedisCouponReader reader;
    @Autowired private RedisTemplate<String, String> redis;
    @MockitoSpyBean private CouponIssueRetryQueue retryQueue;
    @MockitoSpyBean private CouponIssuedWriter writer;
    @MockitoSpyBean private JobLauncher jobLauncher;

    @MockitoBean private CustomKafkaProducer kafkaProducer;
    @MockitoBean private JavaMailSender javaMailSender;
    @MockitoBean private FirebaseApp firebaseApp;
    @MockitoBean private FirebaseMessaging firebaseMessaging;

    @Value("${spring.datasource.url}") private String jdbcUrl;
    @Value("${spring.datasource.username}") private String jdbcUser;
    @Value("${spring.datasource.password}") private String jdbcPassword;

    enum Method { HOT_LOOP, DELAY_QUEUE }

    enum Fault {
        FULL_OUTAGE("A. 전체 장애 (docker stop)"),
        WRITE_REJECT("B. 쓰기만 실패 (coupons_coupon INSERT 거부 트리거)");
        final String title;
        Fault(String title) { this.title = title; }
    }

    // ───────────────────────────── 카운터 ─────────────────────────────

    /** DataSource 를 감싸 커넥션 획득 시도와 실행된 SQL 을 센다. 키별 누적값이고, 구간 값은 스냅샷 차이로 낸다. */
    static final class DbCounter implements QueryExecutionListener {
        private final Map<String, AtomicLong> counts = new ConcurrentHashMap<>();

        void inc(String key) { add(key, 1); }
        void add(String key, long v) { counts.computeIfAbsent(key, k -> new AtomicLong()).addAndGet(v); }

        Map<String, Long> snapshot() {
            Map<String, Long> m = new TreeMap<>();
            counts.forEach((k, v) -> m.put(k, v.get()));
            return m;
        }

        @Override public void beforeQuery(ExecutionInfo info, List<QueryInfo> queries) {}

        @Override
        public void afterQuery(ExecutionInfo info, List<QueryInfo> queries) {
            for (QueryInfo q : queries) {
                // batch 실행이면 파라미터 묶음 수만큼 실제로 실행된다
                int times = Math.max(1, q.getParametersList().size());
                add((info.isSuccess() ? "sql.ok." : "sql.fail.") + category(q.getQuery()), times);
            }
        }

        static String category(String sql) {
            String s = sql.trim().toLowerCase(Locale.ROOT);
            if (s.startsWith("insert") && s.contains("coupons_coupon")) return "쿠폰 INSERT";
            if (s.startsWith("insert") && s.contains("coupon_issuance_outbox_event")) return "Outbox INSERT";
            if (s.startsWith("select") && s.contains("count(") && s.contains("coupons_coupon")) return "스케줄러 발급 수 count";
            if (s.contains("batch_")) return "Spring Batch 메타 (BATCH_*)";
            if (s.contains("coupon_issuance_outbox_event")) return "Outbox 릴레이 조회/갱신";
            return "기타";
        }
    }

    static final class CountingDataSource extends DelegatingDataSource {
        CountingDataSource(DataSource target) { super(target); }

        @Override
        public Connection getConnection() throws SQLException {
            return count(() -> super.getConnection());
        }

        @Override
        public Connection getConnection(String username, String password) throws SQLException {
            return count(() -> super.getConnection(username, password));
        }

        private interface ConnSupplier { Connection get() throws SQLException; }

        private Connection count(ConnSupplier s) throws SQLException {
            COUNTER.inc("conn.attempt");
            long start = System.nanoTime();
            try {
                return s.get();
            } catch (SQLException | RuntimeException e) {
                COUNTER.inc("conn.fail");
                COUNTER.add("conn.failWaitMs", TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - start));
                throw e;
            }
        }
    }

    @TestConfiguration
    static class CountingConfig {
        @Bean
        static BeanPostProcessor countingDataSourcePostProcessor() {
            return new BeanPostProcessor() {
                @Override
                public Object postProcessAfterInitialization(Object bean, String beanName) {
                    if (bean instanceof DataSource ds && "dataSource".equals(beanName)) {
                        return ProxyDataSourceBuilder.create(new CountingDataSource(ds))
                                .name("real-db-outage-counter")
                                .listener(COUNTER)
                                .build();
                    }
                    return bean;
                }
            };
        }
    }

    // ───────────────────────────── 결과 / 리포트 ─────────────────────────────

    record Result(Method method, Fault fault, long faultSec, Map<String, Long> during, Map<String, Long> after,
                  long saved, long queue, long delayed, long dead, long recoverySec, long dbBackSec) {
        long lost() { return ITEMS - saved - queue - delayed - dead; }
        long during(String k) { return during.getOrDefault(k, 0L); }
        long after(String k) { return after.getOrDefault(k, 0L); }
        long sqlTotal(Map<String, Long> m, String prefix) {
            return m.entrySet().stream().filter(e -> e.getKey().startsWith(prefix)).mapToLong(Map.Entry::getValue).sum();
        }
        String line() {
            return String.format("[%s / %s] 장애 %ds | 장애 중: 커넥션 시도 %d(실패 %d) · SQL 성공 %d · SQL 실패 %d · Writer %d · Job 시도 %d"
                            + " | 회복 후: SQL 성공 %d · Writer %d | 저장 %d · 발급 큐 %d · 지연 큐 %d · DEAD %d · 유실 %d | 회복 후 완료 %s",
                    fault.name(), method, faultSec, during("conn.attempt"), during("conn.fail"),
                    sqlTotal(during, "sql.ok."), sqlTotal(during, "sql.fail."), during("writer.call"), during("job.attempt"),
                    sqlTotal(after, "sql.ok."), after("writer.call"),
                    saved, queue, delayed, dead, lost(), recoverySec < 0 ? "-" : recoverySec + "초");
        }
    }

    private static final Map<Fault, Map<Method, Result>> REPORT = new ConcurrentHashMap<>();

    @AfterAll
    static void writeReport() {
        if (REPORT.isEmpty()) return;
        StringBuilder md = new StringBuilder("# 실제 MySQL 장애: 핫 루프 vs 지연 큐 실측\n\n")
                .append(ReportFiles.generatedAt()).append("\n\n")
                .append("**목적**: `hot-loop-vs-delay-queue.md` 의 쓰기 수는 `chunk 쓰기 1 + scan` 으로 계산한 모델 값이다. "
                        + "실제 MySQL 을 멈추거나 쓰기를 거부시켜, 운영 스케줄러·Job 이 DB 에 실제로 보내는 커넥션 시도와 SQL 을 센다.\n\n")
                .append("## 조건\n\n")
                .append("- 환경: MySQL 8 (`docker-compose.test.yml`, localhost:3307) + Redis, `@SpringBootTest` 로 운영 빈 그대로\n")
                .append("- 실제로 도는 것: `CouponRequestJobScheduler`(1초, Job 전에 발급 수 count 조회) · `couponIssueJob`(chunk 10, skip 30, Step retry 없음) · "
                        + "`CouponIssueRetryScheduler`(10초) · Outbox 릴레이(10초)\n")
                .append("- 요청 100건(`1:1` ~ `100:1`)을 장애 시작 직후 발급 큐에 넣는다\n")
                .append("- 핫 루프: `scheduleRetry` 를 spy 로 바꿔 실패 건을 즉시 발급 큐에 `RPUSH` / 지연 큐: 현재 코드 그대로\n")
                .append("- Hikari 기본값 (`connectionTimeout` 30초, 운영 설정에도 별도 값 없음)\n")
                .append("- 측정: DataSource 를 감싸 커넥션 획득 시도/실패, datasource-proxy 로 실제 실행된 SQL(성공/실패), Writer `write()` 호출, `JobLauncher.run` 호출\n")
                .append("- 모델 예측: `HotLoopVsDelayQueueComparisonTest` 와 같은 식 (핫 루프 = 장애 초 × chunk 10개 × 11)\n\n");

        for (Fault fault : Fault.values()) {
            Map<Method, Result> byMethod = REPORT.get(fault);
            if (byMethod == null) continue;
            Result hot = byMethod.get(Method.HOT_LOOP);
            Result delay = byMethod.get(Method.DELAY_QUEUE);
            List<Result> cols = new ArrayList<>();
            if (hot != null) cols.add(hot);
            if (delay != null) cols.add(delay);

            String[] header = new String[cols.size() + 1];
            header[0] = "지표";
            for (int i = 0; i < cols.size(); i++) header[i + 1] = cols.get(i).method() == Method.HOT_LOOP ? "핫 루프" : "지연 큐 (현재)";
            TextTable t = new TextTable(header);

            row(t, cols, "장애 시간", r -> r.faultSec() + "초");
            row(t, cols, "**[장애 중]** DB 커넥션 획득 시도", r -> fmt(r.during("conn.attempt")));
            row(t, cols, "　└ 실패 (실패까지 평균 대기)", r -> fmt(r.during("conn.fail"))
                    + (r.during("conn.fail") == 0 ? "" : String.format(" (%,dms)", r.during("conn.failWaitMs") / r.during("conn.fail"))));
            row(t, cols, "**[장애 중]** 실제 SQL 실행 성공", r -> fmt(r.sqlTotal(r.during(), "sql.ok.")));
            row(t, cols, "**[장애 중]** 실제 SQL 실행 실패", r -> fmt(r.sqlTotal(r.during(), "sql.fail.")));
            Set<String> cats = new TreeSet<>();
            cols.forEach(r -> r.during().keySet().stream().filter(k -> k.startsWith("sql.")).map(k -> k.substring(k.indexOf('.', 4) + 1)).forEach(cats::add));
            for (String c : cats) {
                row(t, cols, "　└ " + c + " (성공 / 실패)", r -> fmt(r.during("sql.ok." + c)) + " / " + fmt(r.during("sql.fail." + c)));
            }
            row(t, cols, "**[장애 중]** Writer `write()` 호출", r -> fmt(r.during("writer.call")));
            row(t, cols, "**[장애 중]** `JobLauncher.run` 호출", r -> fmt(r.during("job.attempt")));
            row(t, cols, "　└ COMPLETED / FAILED / 실행 전 예외", r -> fmt(r.during("job.COMPLETED")) + " / "
                    + fmt(r.during("job.FAILED")) + " / " + fmt(r.during("job.launchError")));
            row(t, cols, "(참고) 모델 예측 쓰기 시도", r -> r.method() == Method.HOT_LOOP
                    ? fmt(r.faultSec() * MODEL_WRITES_PER_SEC) : "-");
            row(t, cols, "**[회복 후]** 실제 SQL 실행 성공", r -> fmt(r.sqlTotal(r.after(), "sql.ok.")));
            row(t, cols, "**[회복 후]** Writer `write()` 호출", r -> fmt(r.after("writer.call")));
            row(t, cols, "저장", r -> fmt(r.saved()));
            row(t, cols, "발급 큐 잔여 · 지연 큐 · DEAD", r -> r.queue() + " · " + r.delayed() + " · " + r.dead());
            row(t, cols, "유실 (Redis 에서 꺼냈는데 어디에도 없음)", r -> fmt(r.lost()));
            row(t, cols, "회복 후 처리 완료까지", r -> r.recoverySec() < 0 ? "완료 안 됨" : r.recoverySec() + "초");
            if (fault == Fault.FULL_OUTAGE) {
                row(t, cols, "(참고) docker start → healthy", r -> r.dbBackSec() + "초");
            }

            md.append("## ").append(fault.title).append("\n\n").append(t.render()).append('\n');
        }
        md.append("> 핫 루프 열의 \"(참고) 모델 예측\" 과 \"실제 SQL\" · \"커넥션 획득 시도\" 를 비교하면 모델이 실측과 얼마나 다른지 보인다.\n");

        var file = ReportFiles.save(ReportFiles.SKIP_RETRY_DIR, "real-db-outage.md", md.toString());
        log.warn("\n{}\n리포트 저장: {}", md, file);
    }

    private static void row(TextTable t, List<Result> cols, String name, java.util.function.Function<Result, String> f) {
        String[] cells = new String[cols.size() + 1];
        cells[0] = name;
        for (int i = 0; i < cols.size(); i++) cells[i + 1] = f.apply(cols.get(i));
        t.row(cells);
    }

    private static String fmt(long v) { return String.format("%,d", v); }

    // ───────────────────────────── 준비 ─────────────────────────────

    @BeforeAll
    static void requireDocker() {
        String status = dockerQuiet("inspect", "-f", "{{.State.Status}}", CONTAINER);
        assumeTrue(status != null && status.contains("running"),
                CONTAINER + " 컨테이너가 없어 skip 합니다 (docker compose -f docker-compose.test.yml up -d --wait)");
    }

    @BeforeEach
    void instrumentSpies() throws Exception {
        doAnswer(inv -> {
            COUNTER.inc("writer.call");
            return inv.callRealMethod();
        }).when(writer).write(any());

        doAnswer(inv -> {
            COUNTER.inc("job.attempt");
            try {
                JobExecution e = (JobExecution) inv.callRealMethod();
                COUNTER.inc("job." + e.getStatus());
                return e;
            } catch (Throwable t) {
                COUNTER.inc("job.launchError");
                throw t;
            }
        }).when(jobLauncher).run(any(), any());
    }

    @AfterEach
    void restoreDb() throws Exception {
        scheduler.cancel();
        if (!dockerQuiet("inspect", "-f", "{{.State.Status}}", CONTAINER).contains("running")) {
            docker("start", CONTAINER);
        }
        waitDbHealthy();
        jdbc("DROP TRIGGER IF EXISTS " + TRIGGER);
    }

    /** 스케줄러를 멈추고 DB·Redis·Reader 버퍼를 비운다 */
    private void reset(Method method) throws Exception {
        scheduler.cancel();
        Thread.sleep(2_000); // 돌고 있던 Job 이 끝나기를 기다린다
        waitDbHealthy();
        jdbc("DROP TRIGGER IF EXISTS " + TRIGGER);
        jdbc("DELETE FROM coupon_issuance_outbox_event");
        jdbc("DELETE FROM coupons_coupon");
        redis.delete(List.of(RedisKey.COUPON_REQUEST_QUEUE_KEY, RedisKey.COUPON_ISSUE_RETRY_ZSET_KEY,
                RedisKey.COUPON_ISSUE_RETRY_COUNT_KEY, RedisKey.COUPON_ISSUE_DEAD_KEY));
        for (int i = 0; i < 1_000 && reader.read() != null; i++) { /* 이전 실행이 남긴 버퍼 비우기 */ }

        Mockito.reset(retryQueue); // spy 의 기본 동작 = 실제 지연 큐
        if (method == Method.HOT_LOOP) {
            doAnswer(inv -> {
                Long userId = inv.getArgument(0);
                Long promotionId = inv.getArgument(1);
                redis.opsForList().rightPush(RedisKey.COUPON_REQUEST_QUEUE_KEY, userId + ":" + promotionId); // 바로 다시 넣음
                return 1L;
            }).when(retryQueue).scheduleRetry(anyLong(), anyLong());
        }
    }

    // ───────────────────────────── 실행 ─────────────────────────────

    private Result run(Method method, Fault fault, Duration faultDuration) throws Exception {
        reset(method);
        log.warn(">>> {} / {} 시작 (장애 {}초)", fault, method, faultDuration.toSeconds());

        // 장애 시작
        if (fault == Fault.FULL_OUTAGE) {
            docker("stop", CONTAINER);
        } else {
            jdbc("CREATE TRIGGER " + TRIGGER + " BEFORE INSERT ON coupons_coupon FOR EACH ROW "
                    + "SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT = 'test: coupon insert rejected'");
        }
        Map<String, Long> s0 = COUNTER.snapshot();
        long faultStart = System.currentTimeMillis();

        List<String> requests = new ArrayList<>();
        for (int u = 1; u <= ITEMS; u++) requests.add(u + ":" + PROMOTION_ID);
        redis.opsForList().rightPushAll(RedisKey.COUPON_REQUEST_QUEUE_KEY, requests);
        scheduler.resume();

        Thread.sleep(Math.max(0, faultStart + faultDuration.toMillis() - System.currentTimeMillis()));

        // 장애 종료
        Map<String, Long> s1 = COUNTER.snapshot();
        long faultEnd = System.currentTimeMillis();
        long dbBackSec = 0;
        if (fault == Fault.FULL_OUTAGE) {
            docker("start", CONTAINER);
            waitDbHealthy();
            dbBackSec = (System.currentTimeMillis() - faultEnd) / 1000;
        } else {
            jdbc("DROP TRIGGER IF EXISTS " + TRIGGER);
        }
        long faultSec = (faultEnd - faultStart) / 1000;

        // 회복 후 관찰: 모두 저장되거나, 발급 큐·지연 큐가 모두 비거나, 상한까지
        long lastSavedAt = -1, prevSaved = 0;
        while (true) {
            Thread.sleep(1_000);
            long now = System.currentTimeMillis();
            long saved = savedCount();
            if (saved > prevSaved) { prevSaved = saved; lastSavedAt = now; }
            boolean drained = queueSize() == 0 && zsetSize() == 0 && now - faultEnd > 15_000;
            if (saved >= ITEMS || drained || now - faultEnd > OBSERVE_CAP.toMillis()) break;
        }
        scheduler.cancel();
        Thread.sleep(3_000); // 돌고 있던 Job 마무리
        Map<String, Long> s2 = COUNTER.snapshot();

        long saved = savedCount();
        Long dead = redis.opsForList().size(RedisKey.COUPON_ISSUE_DEAD_KEY);
        long recoverySec = (saved == ITEMS && lastSavedAt > 0) ? Math.max(0, (lastSavedAt - faultEnd) / 1000) : -1;

        Result r = new Result(method, fault, faultSec, diff(s0, s1), diff(s1, s2),
                saved, queueSize(), zsetSize(), dead == null ? 0 : dead, recoverySec, dbBackSec);
        log.warn(r.line());
        REPORT.computeIfAbsent(fault, k -> new ConcurrentHashMap<>()).put(method, r);
        return r;
    }

    private static Map<String, Long> diff(Map<String, Long> from, Map<String, Long> to) {
        Map<String, Long> d = new TreeMap<>();
        to.forEach((k, v) -> {
            long x = v - from.getOrDefault(k, 0L);
            if (x != 0) d.put(k, x);
        });
        return d;
    }

    // ───────────────────────────── 테스트 ─────────────────────────────

    @Test
    @Order(1)
    @DisplayName("A. 전체 장애: 커넥션을 못 얻어 Job 이 뜨지 않는다 → 핫 루프와 지연 큐 모두 쿠폰 INSERT 0, 회복 후 100건 저장")
    void fullOutage() throws Exception {
        Result hot = run(Method.HOT_LOOP, Fault.FULL_OUTAGE, OUTAGE);
        Result delay = run(Method.DELAY_QUEUE, Fault.FULL_OUTAGE, OUTAGE);

        for (Result r : List.of(hot, delay)) {
            assertThat(r.during("sql.ok.쿠폰 INSERT")).as("장애 중 쿠폰 INSERT 성공").isZero();
            assertThat(r.during("conn.fail")).as("장애 중 커넥션 획득 실패").isPositive();
            assertThat(r.saved()).as("회복 후 저장").isEqualTo(ITEMS);
        }
    }

    @Test
    @Order(2)
    @DisplayName("B. 쓰기만 실패: Job 이 실제로 돌며 INSERT 를 시도한다 → 핫 루프와 지연 큐의 SQL 차이 실측")
    void writeRejected() throws Exception {
        Result hot = run(Method.HOT_LOOP, Fault.WRITE_REJECT, WRITE_FAIL);
        Result delay = run(Method.DELAY_QUEUE, Fault.WRITE_REJECT, WRITE_FAIL);

        for (Result r : List.of(hot, delay)) {
            assertThat(r.during("sql.ok.쿠폰 INSERT")).as("장애 중 쿠폰 INSERT 성공").isZero();
            assertThat(r.saved() + r.queue() + r.delayed() + r.dead() + r.lost()).isEqualTo(ITEMS);
        }
    }

    // ───────────────────────────── 보조 ─────────────────────────────

    /** 측정에 섞이지 않도록 앱 DataSource 가 아닌 별도 JDBC 커넥션을 쓴다 */
    private void jdbc(String sql) throws SQLException {
        try (Connection c = DriverManager.getConnection(jdbcUrl, jdbcUser, jdbcPassword);
             Statement st = c.createStatement()) {
            st.execute(sql);
        }
    }

    private long savedCount() {
        try (Connection c = DriverManager.getConnection(jdbcUrl, jdbcUser, jdbcPassword);
             Statement st = c.createStatement();
             ResultSet rs = st.executeQuery("SELECT COUNT(*) FROM coupons_coupon")) {
            rs.next();
            return rs.getLong(1);
        } catch (SQLException e) {
            return 0;
        }
    }

    private long queueSize() {
        Long n = redis.opsForList().size(RedisKey.COUPON_REQUEST_QUEUE_KEY);
        return n == null ? 0 : n;
    }

    private long zsetSize() {
        Long n = redis.opsForZSet().size(RedisKey.COUPON_ISSUE_RETRY_ZSET_KEY);
        return n == null ? 0 : n;
    }

    private void waitDbHealthy() throws Exception {
        long deadline = System.currentTimeMillis() + 120_000;
        while (System.currentTimeMillis() < deadline) {
            String health = dockerQuiet("inspect", "-f", "{{.State.Health.Status}}", CONTAINER);
            if (health.contains("healthy") && !health.contains("unhealthy")) {
                try (Connection ignored = DriverManager.getConnection(jdbcUrl, jdbcUser, jdbcPassword)) {
                    return;
                } catch (SQLException ignored) {
                    // 포트는 열렸지만 아직 접속 불가
                }
            }
            Thread.sleep(500);
        }
        throw new IllegalStateException(CONTAINER + " 가 120초 안에 healthy 가 되지 않음");
    }

    private static void docker(String... args) throws Exception {
        List<String> cmd = new ArrayList<>();
        cmd.add("docker");
        cmd.addAll(List.of(args));
        Process p = new ProcessBuilder(cmd).redirectErrorStream(true).start();
        String out = new String(p.getInputStream().readAllBytes(), StandardCharsets.UTF_8);
        if (!p.waitFor(120, TimeUnit.SECONDS) || p.exitValue() != 0) {
            throw new IllegalStateException(String.join(" ", cmd) + " 실패: " + out);
        }
    }

    private static String dockerQuiet(String... args) {
        try {
            List<String> cmd = new ArrayList<>();
            cmd.add("docker");
            cmd.addAll(List.of(args));
            Process p = new ProcessBuilder(cmd).redirectErrorStream(true).start();
            String out = new String(p.getInputStream().readAllBytes(), StandardCharsets.UTF_8);
            p.waitFor(30, TimeUnit.SECONDS);
            return out.trim();
        } catch (Exception e) {
            return "";
        }
    }

    private static long envLong(String name, long def) {
        String v = System.getenv(name);
        return v == null || v.isBlank() ? def : Long.parseLong(v.trim());
    }
}

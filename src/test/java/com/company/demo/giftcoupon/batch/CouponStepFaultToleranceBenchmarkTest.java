package com.company.demo.giftcoupon.batch;

import ch.qos.logback.classic.Level;
import com.company.demo.common.report.TextTable;
import com.company.demo.common.response.error.ErrorCode;
import com.company.demo.giftcoupon.batch.exception.RetryInfraException;
import com.company.demo.giftcoupon.batch.exception.SkipDataException;
import lombok.extern.slf4j.Slf4j;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;
import org.slf4j.LoggerFactory;
import org.springframework.batch.core.BatchStatus;
import org.springframework.batch.core.Job;
import org.springframework.batch.core.JobExecution;
import org.springframework.batch.core.JobParametersBuilder;
import org.springframework.batch.core.Step;
import org.springframework.batch.core.StepExecution;
import org.springframework.batch.core.job.builder.JobBuilder;
import org.springframework.batch.core.launch.support.TaskExecutorJobLauncher;
import org.springframework.batch.core.repository.JobRepository;
import org.springframework.batch.core.repository.support.JobRepositoryFactoryBean;
import org.springframework.batch.core.step.builder.SimpleStepBuilder;
import org.springframework.batch.core.step.builder.StepBuilder;
import org.springframework.batch.item.Chunk;
import org.springframework.batch.item.ItemProcessor;
import org.springframework.batch.item.ItemReader;
import org.springframework.batch.item.ItemWriter;
import org.springframework.jdbc.datasource.DataSourceTransactionManager;
import org.springframework.jdbc.datasource.embedded.EmbeddedDatabase;
import org.springframework.jdbc.datasource.embedded.EmbeddedDatabaseBuilder;
import org.springframework.jdbc.datasource.embedded.EmbeddedDatabaseType;
import org.springframework.transaction.support.TransactionSynchronization;
import org.springframework.transaction.support.TransactionSynchronizationManager;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.*;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Function;
import java.util.function.LongPredicate;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * couponIssueStep 에 적용한 skip / retry 정책의 개선 효과를 "개선 전(정책 없음)" 과 "개선 후(skip + retry)" 로 비교한다.
 *
 * <h3>해결하려는 문제</h3>
 * <ol>
 *   <li>개별 데이터 오류로 인한 정상 데이터 유실: Redis Queue 에서 이미 꺼낸 데이터를 복구하지 않는 구조라,
 *       오류 데이터가 섞인 chunk 가 실패하면 같은 chunk 의 정상 요청까지 저장되지 않는다.</li>
 *   <li>일시적 DB 오류로 인한 배치 중단: 재시도로 해결되는 오류에도 Job 전체가 실패해 다음 실행까지 기다려야 한다.</li>
 * </ol>
 *
 * <h3>테스트 시나리오</h3>
 * <ul>
 *   <li>Test 1. 데이터 오류 발생 시 정상 데이터 보호: 1,000건 중 50번째 데이터마다 데이터 오류 (20건, 2%) → 정상 980건</li>
 *   <li>Test 2. 일시적 DB 오류 복구: 1,000건 모두 정상, Writer 에서 재시도하면 성공하는 DB 오류 10회</li>
 *   <li>Test 3. 복합 오류: 1,000건 중 데이터 오류 10건(1%) + 일시적 DB 오류 5회 → 정상 990건</li>
 * </ul>
 *
 * <h3>측정 방식</h3>
 * <ul>
 *   <li>개선 후 Step 은 {@code CouponRequestJobConfig#couponIssueStep()} 과 같다
 *       (chunk=10, retry(RetryInfraException) limit 3, skip(SkipDataException, RetryInfraException) limit 30,
 *       noRollback(SkipDataException)). 개선 전은 같은 Step 에서 fault-tolerant 설정만 뺀다.</li>
 *   <li>Reader 는 Redis LPOP 처럼 "꺼내면 사라지는" 큐다. chunk 가 실패하면 그 chunk 에서 이미 꺼낸 item 은 다시 읽을 수 없다.</li>
 *   <li>Writer 는 DB 왕복 비용을 busy-spin 으로 흉내 내고, <b>트랜잭션이 commit 된 item 만</b> 저장으로 센다.</li>
 *   <li>Job 이 FAILED 되면 운영 스케줄러({@code CouponRequestJobScheduler}, 1초 fixedRate)가 다음 tick 에 다시 실행하는 것을
 *       흉내 내어 큐가 빌 때까지 다시 돌린다. 실제로 기다리지는 않고
 *       {@code 재실행 대기 포함 소요 시간 = 실측 처리 시간 + 실패한 Job 수 × 1초} 로 계산한다.</li>
 *   <li>Spring/MySQL/Redis/Kafka 없이 H2 JobRepository 만 띄우므로 인프라 없이 실행된다.</li>
 * </ul>
 *
 * 결과 표는 로그와 {@code build/reports/skip-retry/*.md} 에 남는다.
 */
@Slf4j
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
@DisplayName("couponIssueStep skip/retry 개선 효과 검증")
class CouponStepFaultToleranceBenchmarkTest {

    // ── 운영 설정과 동일한 값 ──
    private static final int CHUNK_SIZE = 10;
    private static final int RETRY_LIMIT = 3;
    private static final int SKIP_LIMIT = 30;
    private static final Duration SCHEDULER_INTERVAL = Duration.ofSeconds(1); // CouponRequestJobScheduler.INTERVAL

    // ── 부하 / 지연 모델 ──
    private static final int TOTAL_ITEMS = 1_000;
    private static final long WRITE_ROUND_TRIP_NANOS = 2_000_000; // write 호출 1번당 DB 왕복 2ms
    private static final long WRITE_PER_ITEM_NANOS = 100_000;     // item 1건당 insert 0.1ms
    private static final long PROCESS_PER_ITEM_NANOS = 50_000;    // processor item 1건당 0.05ms
    private static final int MEASURED_REPEATS = 3;                // 시간은 3회 측정 후 중앙값 사용
    private static final int MAX_RUNS = 200;                      // 무한 재실행 방지

    private static final Path REPORT_DIR = Path.of("build", "reports", "skip-retry");

    private EmbeddedDatabase dataSource;
    private DataSourceTransactionManager txManager;
    private JobRepository jobRepository;
    private TaskExecutorJobLauncher jobLauncher;
    private Level originalRootLevel;

    // ───────────────────────── 정책 / 시나리오 ─────────────────────────

    enum Policy {
        BEFORE("개선 전 (정책 없음)", false),
        AFTER("개선 후 (skip + retry)", true);

        final String label;
        final boolean faultTolerant;

        Policy(String label, boolean faultTolerant) {
            this.label = label;
            this.faultTolerant = faultTolerant;
        }
    }

    /**
     * 장애 프로파일.
     * badData        : processor 에서 SkipDataException(데이터 오류) 을 던지는 id
     * transientWrite : 처음 write 될 때 1번만 RetryInfraException 을 던지는 id (재시도하면 성공하는 일시적 DB 오류)
     */
    record FaultProfile(String name, String purpose, LongPredicate badData, Set<Long> transientWrite) {
        long badDataCount() {
            long count = 0;
            for (long id = 1; id <= TOTAL_ITEMS; id++) if (badData.test(id)) count++;
            return count;
        }

        long expectedValid() {
            return TOTAL_ITEMS - badDataCount();
        }
    }

    // ───────────────────────── 준비 / 정리 ─────────────────────────

    @BeforeAll
    void setUp() throws Exception {
        // Spring Boot 없이 실행되므로 logback 기본값(DEBUG)이 그대로 적용된다. 로그 출력이 시간 측정을 왜곡하지 않도록 낮춘다.
        ch.qos.logback.classic.Logger root =
                (ch.qos.logback.classic.Logger) LoggerFactory.getLogger(org.slf4j.Logger.ROOT_LOGGER_NAME);
        originalRootLevel = root.getLevel();
        root.setLevel(Level.WARN);
        ((ch.qos.logback.classic.Logger) LoggerFactory.getLogger(getClass())).setLevel(Level.INFO);
        // 장애를 일부러 넣으므로 Spring Batch 가 매 실패마다 남기는 ERROR + 스택 트레이스(수백 건)는 끈다.
        batchLogger().setLevel(Level.OFF);

        dataSource = new EmbeddedDatabaseBuilder()
                .generateUniqueName(true)
                .setType(EmbeddedDatabaseType.H2)
                .addScript("classpath:org/springframework/batch/core/schema-h2.sql")
                .build();
        txManager = new DataSourceTransactionManager(dataSource);

        JobRepositoryFactoryBean factory = new JobRepositoryFactoryBean();
        factory.setDataSource(dataSource);
        factory.setTransactionManager(txManager);
        factory.afterPropertiesSet();
        jobRepository = factory.getObject();

        jobLauncher = new TaskExecutorJobLauncher();
        jobLauncher.setJobRepository(jobRepository);
        jobLauncher.afterPropertiesSet();

        // JIT 워밍업 (측정에 포함하지 않음)
        FaultProfile warmUp = mixedFaults();
        for (int i = 0; i < 3; i++) {
            for (Policy p : Policy.values()) runScenario(p, warmUp);
        }
    }

    @AfterAll
    void tearDown() {
        if (dataSource != null) dataSource.shutdown();
        batchLogger().setLevel(null); // 상위 로거 설정을 다시 따르게 한다
        ((ch.qos.logback.classic.Logger) LoggerFactory.getLogger(org.slf4j.Logger.ROOT_LOGGER_NAME))
                .setLevel(originalRootLevel);
    }

    private static ch.qos.logback.classic.Logger batchLogger() {
        return (ch.qos.logback.classic.Logger) LoggerFactory.getLogger("org.springframework.batch");
    }

    // ───────────────────────── 테스트 ─────────────────────────

    @Test
    @DisplayName("Test 1. 데이터 오류 발생 시 정상 데이터 보호: 데이터 오류 20건(2%) → 개선 후 정상 980건 모두 저장, Job 실패 0회")
    void test1_dataFaults_protectValidData() {
        FaultProfile profile = new FaultProfile(
                "데이터 오류 발생 시 정상 데이터 보호 검증",
                "오류 데이터가 포함된 Chunk 에서 정상 데이터까지 미저장되는 문제를 해결했는지 확인한다.",
                id -> id % 50 == 0, // 50번째 데이터마다 데이터 오류 → 20건
                Set.of());
        Map<Policy, Result> r = measure(profile);
        report("1-data-faults", 1, profile, r);

        assertThat(profile.badDataCount()).isEqualTo(20);
        assertThat(profile.expectedValid()).isEqualTo(980);

        Result before = r.get(Policy.BEFORE);
        Result after = r.get(Policy.AFTER);

        // 개선 전: 오류 1건마다 그 chunk 의 정상 9건까지 저장되지 않고 Job 이 실패한다
        assertThat(before.committed).isEqualTo(800);
        assertThat(before.lost).isEqualTo(180);
        assertThat(before.failedRuns).isEqualTo(20);

        // 개선 후: 오류 데이터만 skip 되고 정상 데이터는 모두 저장된다
        assertThat(after.committed).isEqualTo(980);
        assertThat(after.lost).isZero();
        assertThat(after.failedRuns).isZero();
        assertThat(after.processSkips).isEqualTo(20);
        assertThat(after.duplicates).isZero();
    }

    @Test
    @DisplayName("Test 2. 일시적 DB 오류 복구: DB 오류 10회 → 개선 후 retry 로 복구해 1,000건 모두 저장, Job 실패 0회")
    void test2_transientDbFaults_recoverWithRetry() {
        FaultProfile profile = new FaultProfile(
                "일시적 DB 오류 발생 시 복구 능력 검증",
                "일시적인 DB 오류가 발생하더라도 Job 을 중단하지 않고 정상적으로 처리하는지 확인한다.",
                id -> false, // 모두 정상 데이터
                Set.of(15L, 105L, 205L, 305L, 405L, 505L, 605L, 705L, 805L, 905L)); // DB 오류 10회
        Map<Policy, Result> r = measure(profile);
        report("2-transient-db-faults", 2, profile, r);

        Result before = r.get(Policy.BEFORE);
        Result after = r.get(Policy.AFTER);

        // 개선 전: DB 오류 1회마다 Job 이 실패하고 그 chunk 10건이 저장되지 않는다
        assertThat(before.committed).isEqualTo(900);
        assertThat(before.failedRuns).isEqualTo(10);

        // 개선 후: 같은 Job 안에서 retry 로 복구한다
        assertThat(after.committed).isEqualTo(1_000);
        assertThat(after.lost).isZero();
        assertThat(after.failedRuns).isZero();
        assertThat(after.dbFaults).isEqualTo(10);
        assertThat(after.writeSkips).isZero(); // 모두 retry 로 복구되어 skip 까지 가지 않는다
        assertThat(after.duplicates).isZero();

        // 재실행 대기가 없으므로 전체 처리 시간이 짧다
        assertThat(after.effectiveMillis).isLessThan(before.effectiveMillis);
    }

    @Test
    @DisplayName("Test 3. 복합 오류 안정성: 데이터 오류 10건(1%) + DB 오류 5회 → 개선 후 skip 과 retry 가 함께 동작해 정상 990건 저장, Job 실패 0회")
    void test3_mixedFaults_skipAndRetryTogether() {
        FaultProfile profile = mixedFaults();
        Map<Policy, Result> r = measure(profile);
        report("3-mixed-faults", 3, profile, r);

        assertThat(profile.badDataCount()).isEqualTo(10);
        assertThat(profile.expectedValid()).isEqualTo(990);

        Result before = r.get(Policy.BEFORE);
        Result after = r.get(Policy.AFTER);

        // 개선 전: 데이터 오류 10 + DB 오류 5 → Job 실패 15번, 실패한 chunk 의 정상 데이터 유실
        assertThat(before.failedRuns).isEqualTo(15);
        assertThat(before.lost).isPositive();

        // 개선 후: 데이터 오류는 skip, DB 오류는 retry 로 복구
        assertThat(after.committed).isEqualTo(990);
        assertThat(after.lost).isZero();
        assertThat(after.failedRuns).isZero();
        assertThat(after.processSkips).isEqualTo(10); // skip 동작
        assertThat(after.dbFaults).isEqualTo(5);      // DB 오류 5회 발생
        assertThat(after.writeSkips).isZero();        // 전부 retry 로 복구 (retry 동작)
        assertThat(after.duplicates).isZero();
        assertThat(after.effectiveMillis).isLessThan(before.effectiveMillis);
    }

    private FaultProfile mixedFaults() {
        return new FaultProfile(
                "복합 오류 상황에서의 안정성 검증",
                "서로 다른 오류가 혼재하는 환경에서도 Skip 과 Retry 가 정상적으로 동작하여 데이터 유실과 Job 중단을 방지하는지 확인한다.",
                id -> id % 100 == 0, // 데이터 오류 10건 (1%)
                Set.of(55L, 255L, 455L, 655L, 855L)); // DB 오류 5회
    }

    // ───────────────────────── 실행 / 측정 ─────────────────────────

    private Map<Policy, Result> measure(FaultProfile profile) {
        Map<Policy, Result> results = new LinkedHashMap<>();
        for (Policy policy : Policy.values()) {
            List<Result> samples = new ArrayList<>();
            for (int i = 0; i < MEASURED_REPEATS; i++) samples.add(runScenario(policy, profile));
            samples.sort(Comparator.comparingDouble(s -> s.elapsedMillis));
            results.put(policy, samples.get(samples.size() / 2)); // 중앙값 (건수 지표는 매 회 동일)
        }
        return results;
    }

    private Result runScenario(Policy policy, FaultProfile profile) {
        Queue<Long> queue = new ConcurrentLinkedQueue<>();
        for (long id = 1; id <= TOTAL_ITEMS; id++) queue.add(id);

        DestructiveQueueReader reader = new DestructiveQueueReader(queue);
        FakeCouponProcessor processor = new FakeCouponProcessor(profile.badData());
        FakeCouponWriter writer = new FakeCouponWriter(profile.transientWrite());

        Result result = new Result(policy);
        String scenarioKey = UUID.randomUUID().toString();
        long start = System.nanoTime();

        // 운영 스케줄러처럼: 큐에 남은 게 있으면 다시 실행
        while (!queue.isEmpty() && result.runs < MAX_RUNS) {
            result.runs++;
            Job job = new JobBuilder("couponIssueBenchmarkJob", jobRepository)
                    .start(buildStep(policy, reader, processor, writer))
                    .build();
            JobExecution execution;
            try {
                execution = jobLauncher.run(job, new JobParametersBuilder()
                        .addString("scenario", scenarioKey)
                        .addLong("run", (long) result.runs)
                        .toJobParameters());
            } catch (Exception e) {
                throw new IllegalStateException(e);
            }
            if (execution.getStatus() != BatchStatus.COMPLETED) result.failedRuns++;
            for (StepExecution se : execution.getStepExecutions()) {
                result.processSkips += se.getProcessSkipCount();
                result.writeSkips += se.getWriteSkipCount();
            }
        }

        result.elapsedMillis = (System.nanoTime() - start) / 1_000_000.0;
        result.effectiveMillis = result.elapsedMillis + result.failedRuns * (double) SCHEDULER_INTERVAL.toMillis();
        result.expectedValid = profile.expectedValid();
        result.committed = writer.committed.size();
        result.duplicates = writer.duplicates.get();
        result.lost = result.expectedValid - result.committed;
        result.dbFaults = writer.failures.get();
        return result;
    }

    /** CouponRequestJobConfig#couponIssueStep 과 같은 모양. 개선 전은 fault-tolerant 설정만 뺀다. */
    private Step buildStep(Policy policy, ItemReader<Long> reader, ItemProcessor<Long, Long> processor, ItemWriter<Long> writer) {
        SimpleStepBuilder<Long, Long> builder = new StepBuilder("couponIssueBenchmarkStep", jobRepository)
                .<Long, Long>chunk(CHUNK_SIZE, txManager)
                .reader(reader)
                .processor(processor)
                .writer(writer);

        if (!policy.faultTolerant) return builder.build();

        return builder.faultTolerant()
                // 인프라성 예외는 retry
                .retry(RetryInfraException.class)
                .retryLimit(RETRY_LIMIT)
                .noRetry(SkipDataException.class)
                // 데이터성 예외는 skip
                .skip(SkipDataException.class)
                .skip(RetryInfraException.class)
                .skipLimit(SKIP_LIMIT)
                .noRollback(SkipDataException.class)
                .build();
    }

    // ───────────────────────── 리포트 ─────────────────────────

    /** 검증 지표(행) × 개선 전/후(열) 표. */
    private void report(String name, int number, FaultProfile profile, Map<Policy, Result> results) {
        List<Result> rs = new ArrayList<>(results.values());
        TextTable t = new TextTable("검증 지표", Policy.BEFORE.label, Policy.AFTER.label);

        row(t, "정상 데이터 저장", rs, r -> String.format("%,d건 / %,d건", r.committed, r.expectedValid));
        row(t, "정상 데이터 미저장", rs, r -> String.format("%,d건", r.lost));
        row(t, "Job 실패", rs, r -> String.format("%d회", r.failedRuns));
        row(t, "재실행 대기 포함 소요 시간", rs, r -> duration(r.effectiveMillis));
        row(t, "데이터 오류 skip", rs, r -> String.format("%d건", r.processSkips));
        row(t, "DB 오류 발생 (retry 로 복구)", rs,
                r -> String.format("%d회 (%d회)", r.dbFaults, r.policy.faultTolerant ? r.dbFaults - r.writeSkips : 0));
        row(t, "중복 저장", rs, r -> String.format("%d건", r.duplicates));

        String table = String.format("### Test %d. %s%n", number, profile.name())
                + String.format("> 전체 요청 %,d건 · 데이터 오류 %,d건 · 일시적 DB 오류 %d회 · 정상 데이터 %,d건 · chunk %d · Job 실패 시 재실행 대기 %ds%n",
                        TOTAL_ITEMS, profile.badDataCount(), profile.transientWrite().size(), profile.expectedValid(),
                        CHUNK_SIZE, SCHEDULER_INTERVAL.toSeconds())
                + String.format("> 검증 목적: %s%n%n", profile.purpose())
                + t.render();
        log.info("\n{}", table);
        try {
            Files.createDirectories(REPORT_DIR);
            Files.writeString(REPORT_DIR.resolve(name + ".md"), table, StandardCharsets.UTF_8);
        } catch (IOException e) {
            log.warn("리포트 파일 저장 실패: {}", e.toString());
        }
    }

    private static void row(TextTable t, String name, List<Result> rs, Function<Result, String> cell) {
        String[] cells = new String[rs.size() + 1];
        cells[0] = name;
        for (int i = 0; i < rs.size(); i++) cells[i + 1] = cell.apply(rs.get(i));
        t.row(cells);
    }

    /** 1초 미만은 ms, 그 이상은 초로 표기한다. */
    private static String duration(double millis) {
        return millis < 999.5 ? String.format("%,.0fms", millis) : String.format("%,.1f초", millis / 1000);
    }

    // ───────────────────────── 측정용 컴포넌트 ─────────────────────────

    static final class Result {
        final Policy policy;
        int runs;
        int failedRuns;
        long expectedValid;
        long committed;
        long lost;
        int duplicates;
        long processSkips;
        long writeSkips;
        int dbFaults;
        double elapsedMillis;
        double effectiveMillis;

        Result(Policy policy) {
            this.policy = policy;
        }
    }

    /** Redis LPOP 처럼 한 번 꺼낸 item 은 큐에서 사라진다. */
    static final class DestructiveQueueReader implements ItemReader<Long> {
        private final Queue<Long> queue;

        DestructiveQueueReader(Queue<Long> queue) {
            this.queue = queue;
        }

        @Override
        public Long read() {
            return queue.poll();
        }
    }

    /** CouponIssueProcessor 처럼 비즈니스 규칙 위반은 SkipDataException 으로 던진다. */
    static final class FakeCouponProcessor implements ItemProcessor<Long, Long> {
        private final LongPredicate badData;

        FakeCouponProcessor(LongPredicate badData) {
            this.badData = badData;
        }

        @Override
        public Long process(Long id) {
            spin(PROCESS_PER_ITEM_NANOS);
            if (badData.test(id)) throw new SkipDataException(ErrorCode.BUSINESS_RULE);
            return id;
        }
    }

    /** CouponIssuedWriter 처럼 DB 오류는 RetryInfraException 으로 던진다. commit 된 item 만 저장 완료로 센다. */
    static final class FakeCouponWriter implements ItemWriter<Long> {
        private final Set<Long> pendingTransient;
        final Set<Long> committed = ConcurrentHashMap.newKeySet();
        final AtomicInteger duplicates = new AtomicInteger();
        final AtomicInteger failures = new AtomicInteger();

        FakeCouponWriter(Set<Long> transientFaults) {
            this.pendingTransient = ConcurrentHashMap.newKeySet();
            this.pendingTransient.addAll(transientFaults);
        }

        @Override
        public void write(Chunk<? extends Long> chunk) {
            spin(WRITE_ROUND_TRIP_NANOS + WRITE_PER_ITEM_NANOS * chunk.size());

            for (Long id : chunk) {
                if (pendingTransient.remove(id)) { // 처음 한 번만 실패 → 재시도하면 성공
                    failures.incrementAndGet();
                    throw new RetryInfraException(ErrorCode.DB_CONNECTION_FAILED);
                }
            }

            List<Long> written = new ArrayList<>(chunk.getItems());
            TransactionSynchronizationManager.registerSynchronization(new TransactionSynchronization() {
                @Override
                public void afterCommit() {
                    for (Long id : written) {
                        if (!committed.add(id)) duplicates.incrementAndGet();
                    }
                }
            });
        }
    }

    /** Windows 의 sleep 해상도(최대 ~15ms) 영향을 피하려고 busy-spin 으로 지연을 흉내 낸다. */
    private static void spin(long nanos) {
        long end = System.nanoTime() + nanos;
        while (System.nanoTime() < end) Thread.onSpinWait();
    }
}

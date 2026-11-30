package com.company.demo.giftcoupon.batch;

import com.company.demo.common.client.CustomKafkaProducer;
import com.company.demo.common.constant.EventType;
import com.company.demo.common.constant.RedisKey;
import com.company.demo.common.report.ReportFiles;
import com.company.demo.common.report.TextTable;
import com.company.demo.giftcoupon.batch.exception.CouponSkipListener;
import com.company.demo.giftcoupon.batch.exception.DataIntegritySkipException;
import com.company.demo.giftcoupon.batch.exception.RetryInfraException;
import com.company.demo.giftcoupon.batch.exception.SkipDataException;
import com.company.demo.giftcoupon.domain.entity.Coupon;
import com.company.demo.giftcoupon.domain.repository.CouponRepository;
import com.company.demo.giftcoupon.outbox.domain.repository.CouponIssuanceOutboxRepository;
import com.google.firebase.FirebaseApp;
import com.google.firebase.messaging.FirebaseMessaging;
import lombok.extern.slf4j.Slf4j;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.springframework.batch.core.BatchStatus;
import org.springframework.batch.core.Job;
import org.springframework.batch.core.JobExecution;
import org.springframework.batch.core.JobParametersBuilder;
import org.springframework.batch.core.StepExecution;
import org.springframework.batch.core.job.builder.JobBuilder;
import org.springframework.batch.core.launch.JobLauncher;
import org.springframework.batch.core.repository.JobRepository;
import org.springframework.batch.core.step.builder.StepBuilder;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.data.redis.core.RedisTemplate;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.mail.javamail.JavaMailSender;
import org.springframework.test.context.ActiveProfiles;
import org.springframework.test.context.TestPropertySource;
import org.springframework.test.context.bean.override.mockito.MockitoBean;
import org.springframework.test.context.bean.override.mockito.MockitoSpyBean;
import org.springframework.dao.DataAccessResourceFailureException;
import org.springframework.transaction.PlatformTransactionManager;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Collectors;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doAnswer;

/**
 * 테스트 3. Skip 및 UNIQUE 제약조건 위반 — 개선 후(skip + retry) vs 비교군(fault-tolerant 없음).
 *
 * <ul>
 *   <li>개선 후: 운영 couponIssueJob 그대로 (chunk 10, skip limit 30, noRollback(SkipDataException), Step retry 없음)</li>
 *   <li>비교군: 같은 Reader / Processor / Writer, chunk 10, {@code faultTolerant()} 설정만 뺀 Step</li>
 * </ul>
 * 운영 스케줄러(CouponRequestJobScheduler)는 Job 이 실패해도 1초 뒤 다시 실행한다.
 * 이를 흉내 내어 두 Job 모두 "발급 큐가 비고 Job 이 COMPLETED 될 때까지" 반복 실행하고,
 * Redis 에서 이미 꺼냈는데 저장되지 못한 정상 요청(유실)을 센다.
 *
 * 사전 조건: docker-compose.test.yml 의 MySQL(localhost:3307) 과 Redis(localhost:6379)
 */
@Slf4j
@SpringBootTest
@ActiveProfiles("test")
@TestPropertySource(properties = {
        "logging.level.org.apache.kafka=ERROR",
        "logging.level.org.springframework.kafka=ERROR",
        "coupon.issue-retry.enabled=false"
})
@DisplayName("테스트 3. Skip 및 UNIQUE 제약조건 위반 (MySQL 8 + Redis)")
class CouponIssueStepSkipIntegrationTest {

    private static final long PROMOTION_ID = 1L;
    private static final int TOTAL_REQUESTS = 100;
    private static final int MAX_RUNS = 50; // 무한 재실행 방지

    @Autowired private JobLauncher jobLauncher;
    @Autowired @Qualifier("couponIssueJob") private Job couponIssueJob;
    @Autowired private JobRepository jobRepository;
    @Autowired private PlatformTransactionManager transactionManager;
    @Autowired private RedisCouponReader reader;
    @Autowired private CouponIssueProcessor processor;
    @Autowired private CouponIssuedWriter writer;
    @Autowired private CouponSkipListener couponSkipListener;
    // 3-C 에서 특정 save() 만 일시적으로 실패시키기 위해 spy. stub 하지 않은 호출은 실제 MySQL 로 위임된다
    @MockitoSpyBean private CouponRepository couponRepository;
    @Autowired private CouponIssuanceOutboxRepository outboxRepository;
    @Autowired private RedisTemplate<String, String> redisTemplate;
    @Autowired private JdbcTemplate jdbcTemplate;

    @MockitoBean private CouponRequestJobScheduler couponRequestJobScheduler;
    @MockitoBean private CustomKafkaProducer kafkaProducer;
    @MockitoBean private JavaMailSender javaMailSender;
    @MockitoBean private FirebaseApp firebaseApp;
    @MockitoBean private FirebaseMessaging firebaseMessaging;

    // ───────────────────────────── 지표 리포트 ─────────────────────────────

    /** 한 번의 시나리오 실행에서 뽑은 지표 */
    record Metrics(long expected, long saved, long delayed, int runs, int failedRuns, long skip,
                   long rollback, long outbox, long duplicates, Integer saveCalls) {
        long lost() { return expected - saved - delayed; }
    }

    record Scenario(String id, String title, String purpose, List<String> conditions, List<String> columns) {}

    private static final String NONE = "비교군 (skip·retry 없음)";
    private static final String IMPROVED = "개선 후 (skip)";
    private static final String C_NONE = "비교군① fault-tolerant 없음";
    private static final String C_SKIP_ONLY = "현재 운영 (skip만)";
    private static final String C_RETRY = "제거한 구성 (retry+skip)";

    private static final List<Scenario> SCENARIOS = List.of(
            new Scenario("3-A", "SkipDataException",
                    "잘못된 데이터만 제외하고, 같은 chunk 의 정상 데이터는 롤백 없이 저장되는지 검증한다.",
                    List.of(
                            "발급 큐(Redis `coupon:request:queue`)에 요청 100건: 정상 90건(user 1~90, promotion 1) + 잘못된 10건",
                            "잘못된 데이터는 chunk(10건)마다 1건씩, 각 chunk 의 10번째 자리에 둔다",
                            "chunk 1~5: 포맷 오류 5건 (`invalid-format-0` 등, 콜론 없음) → Reader 가 `SkipDataException(INVALID_FORMAT)`",
                            "chunk 6~10: 비즈니스 오류 5건 (`user5:1` 등, userId 가 숫자 아님) → Processor 가 `IllegalArgumentException` 을 `SkipDataException(BUSINESS_RULE)` 으로 변환",
                            "개선 후: 운영 `couponIssueJob` 그대로 (chunk 10 · `skipLimit(30)` · `noRollback(SkipDataException)`)",
                            "비교군: 같은 Reader·Processor·Writer, chunk 10, `faultTolerant()` 이하 설정만 뺀 Step",
                            "기대: 정상 쿠폰 90건 · skip 10건 · Outbox 90건 · Job COMPLETED"),
                    List.of(NONE, IMPROVED)),
            new Scenario("3-B", "UNIQUE 제약조건 위반",
                    "UNIQUE 위반으로 chunk 가 롤백되더라도, scan 을 통해 같은 chunk 의 정상 데이터가 보존되는지 검증한다.",
                    List.of(
                            "DB 제약: `coupons_coupon` 의 `uk_coupon_user_promotion (user_id, promotion_id)` (테스트 시작 전 존재 확인, 없으면 생성)",
                            "기존 쿠폰 10건: user 1~10, promotion 1 (테스트 전에 직접 저장)",
                            "신규 요청 100건: chunk 마다 신규 9건(user 11~100) + 이미 발급된 user 1건(chunk n 에 user n), 중복은 각 chunk 의 10번째 자리",
                            "중복 INSERT 는 `DataIntegrityViolationException` → Writer 가 `DataIntegritySkipException` 으로 변환 (retry 대상 아님, 롤백 대상)",
                            "개선 후: 운영 `couponIssueJob` 그대로 (`skip(DataIntegritySkipException)` 포함)",
                            "비교군: `faultTolerant()` 이하 설정만 뺀 Step (DB 유니크 제약은 그대로)",
                            "기대: 신규 쿠폰 90건 · 중복 10건 skip · Outbox 90건 · 최종 중복 발급 0건"),
                    List.of(NONE, IMPROVED)),
            new Scenario("3-C", "일시적 DB 오류 (Step retry 제거 영향)",
                    "Step retry 를 뺀 현재 구성(skip만)에서 일시적 DB 오류 건이 유실 없이 지연 큐로 넘어가는지, 제거한 retry+skip 구성과 비교해 검증한다.",
                    List.of(
                            "발급 큐에 정상 요청 100건: user 1~100, promotion 1 (잘못된 데이터 없음)",
                            "오류 주입: chunk 마다 5번째 user(5, 15, …, 95) 10명의 `save()` 가 처음 2번은 `DataAccessResourceFailureException` 을 던지고 3번째부터 실제로 저장 (Mockito spy, 나머지 호출은 실제 MySQL)",
                            "Writer 는 이 예외를 `RetryInfraException(DB_CONNECTION_FAILED)` 으로 변환",
                            "현재 운영: `couponIssueJob` 그대로 (skip · 리스너, Step retry 없음)",
                            "비교군①: `faultTolerant()` 이하 설정만 뺀 Step",
                            "제거한 구성: 현재 운영에 `retry(RetryInfraException)` · `retryLimit(3)` 을 더한 Step (이전 운영 설정). "
                                    + "일시적 오류는 그 자리에서 복구하지만, 오류가 계속되면 Spring Batch 5.2 의 retry 키 문제로 Step 이 실패해 chunk 가 유실된다 (`real-db-outage.md` B)",
                            "기대: 현재 운영은 유실 0 · 오류 건 10건은 지연 큐로 (최소 1분 뒤 재처리)"),
                    List.of(C_NONE, C_SKIP_ONLY, C_RETRY)));

    /** 표 아래 해석: 측정값을 넣어 왜 그런 숫자가 나왔는지 설명한다 */
    private static List<String> interpret(String id, Map<String, Metrics> m) {
        List<String> lines = new ArrayList<>();
        switch (id) {
            case "3-A" -> {
                Metrics b = m.get(NONE), a = m.get(IMPROVED);
                if (b != null) {
                    lines.add(String.format("비교군: chunk 마다 잘못된 데이터가 1건씩 있어 chunk %d개가 모두 실패했다(FAILED Job %d회). "
                            + "실패한 chunk 의 정상 요청 9건은 Reader 가 이미 Redis 에서 `LPOP` 으로 꺼낸 뒤라 다음 실행에서 다시 읽을 수 없다. "
                            + "그래서 정상 요청 %d건이 모두 유실되고 저장은 %d건이다.", b.failedRuns(), b.failedRuns(), b.lost(), b.saved()));
                    lines.add(String.format("비교군의 Job 실행 %d회는 chunk 마다 실패한 %d회에, 큐가 빈 것을 확인하고 COMPLETED 로 끝난 마지막 1회를 더한 값이다.",
                            b.runs(), b.failedRuns()));
                }
                if (a != null) {
                    lines.add(String.format("개선 후: 포맷 오류는 Reader 단계에서, 비즈니스 오류는 Processor 단계에서 skip 됐다(skip %d건). "
                            + "`SkipDataException` 은 `noRollback` 이라 롤백 %d회로, Job %d회 실행에서 정상 요청 %d건이 모두 저장됐다(Outbox %d건).",
                            a.skip(), a.rollback(), a.runs(), a.saved(), a.outbox()));
                }
            }
            case "3-B" -> {
                Metrics b = m.get(NONE), a = m.get(IMPROVED);
                if (b != null) {
                    lines.add(String.format("비교군: 중복 1건 때문에 chunk 가 롤백되면 같은 chunk 의 신규 요청 9건도 함께 롤백된다. "
                            + "skip 이 없어 Step 이 실패했고(FAILED Job %d회), 신규 요청 %d건이 유실됐다.", b.failedRuns(), b.lost()));
                    lines.add(String.format("비교군도 중복 발급이 %d건인 것은 DB 유니크 제약이 막았기 때문이다. 제약만 있고 skip 이 없으면, 중복을 막는 대가로 정상 요청이 사라진다.",
                            b.duplicates()));
                }
                if (a != null) {
                    lines.add(String.format("개선 후: 중복 건은 `DataIntegritySkipException` 으로 재시도 없이 skip 됐다(skip %d건). "
                            + "chunk 는 롤백됐지만 scan 모드에서 한 건씩 각자 트랜잭션으로 다시 써서 신규 %d건을 보존했다. 최종 중복 발급은 %d건이다.",
                            a.skip(), a.saved(), a.duplicates()));
                    lines.add(String.format("개선 후 롤백 %d회는 중복이 섞인 chunk 마다 2번씩(chunk 전체 1번 + scan 에서 중복 건 1번) 일어난 값이다. "
                            + "롤백은 늘었지만 정상 요청은 하나도 잃지 않았다.", a.rollback()));
                }
            }
            case "3-C" -> {
                Metrics n = m.get(C_NONE), s = m.get(C_SKIP_ONLY), a = m.get(C_RETRY);
                if (n != null) {
                    lines.add(String.format("비교군①: chunk 마다 5번째 save() 에서 실패해 chunk %d개가 모두 롤백됐다. 리스너도 없어 지연 큐에도 남지 않았고, %d건이 유실됐다. "
                            + "save() %s회는 chunk 마다 5번(1~4번째 성공 + 5번째 실패)이다.", n.failedRuns(), n.lost(), fmtNum(n.saveCalls())));
                }
                if (s != null) {
                    lines.add(String.format("현재 운영(skip만): chunk 가 실패하면 scan 모드로 한 건씩 다시 쓰는데, 오류 건은 이때가 두 번째 시도라 또 실패해 skip 됐다(skip %d건). "
                            + "유실은 %d건이지만 %d건이 지연 큐로 넘어가 최소 1분 뒤에야 발급된다. save() %s회는 chunk 마다 첫 시도 5번 + scan 10번이다.",
                            s.skip(), s.lost(), s.delayed(), fmtNum(s.saveCalls())));
                }
                if (a != null) {
                    lines.add(String.format("제거한 구성(retry+skip): chunk 를 두 번 롤백하고(롤백 %d회) 다시 쓴 끝에 세 번째 시도에서 성공해, %d건이 모두 이번 실행에서 저장됐다. "
                            + "skip %d건 · 지연 큐 %d건으로 재처리까지 가지 않았다. 대신 다시 쓰는 만큼 save() 가 %s회로 가장 많다(chunk 마다 5 + 5 + 10).",
                            a.rollback(), a.saved(), a.skip(), a.delayed(), fmtNum(a.saveCalls())));
                    lines.add("정리: 유실 방지는 skip + 지연 큐(현재 운영)로 된다. Step retry 는 일시적 오류를 그 자리에서 복구하지만, "
                            + "오류가 retry 를 다 쓸 만큼 계속되면 Step 이 `cache key has changed` 로 실패해 chunk 가 유실되므로 뺐다. 대가는 일시적 오류 건이 최소 1분 늦게 발급되는 것이다.");
                }
            }
            default -> { }
        }
        return lines;
    }

    private static String fmtNum(Integer v) {
        return v == null ? "-" : String.format("%,d", v);
    }

    private static final Map<String, Map<String, Metrics>> REPORT = new ConcurrentHashMap<>();

    private static void record(String scenarioId, String column, Metrics m) {
        REPORT.computeIfAbsent(scenarioId, k -> new ConcurrentHashMap<>()).put(column, m);
    }

    private Metrics metrics(RunResult r, long expected, long existing, Integer saveCalls) {
        return new Metrics(expected, r.coupons() - existing, delayedRetryCount(), r.runs(), r.failedRuns(),
                r.skip(), r.rollback(), r.outbox(), r.duplicates(), saveCalls);
    }

    @AfterAll
    static void writeReport() {
        StringBuilder md = new StringBuilder("# 테스트 3. Skip · UNIQUE · Retry 개선 결과\n\n")
                .append(ReportFiles.generatedAt()).append("\n\n")
                .append("## 공통 조건\n\n")
                .append("- 환경: MySQL 8 (`docker-compose.test.yml`, localhost:3307) + Redis (localhost:6379), `@SpringBootTest` 로 실제 `couponIssueJob` 실행\n")
                .append("- 외부 의존 차단: Kafka producer · 메일 · Firebase 는 mock, 운영 발급 스케줄러(`CouponRequestJobScheduler`)와 지연 큐 이동 스케줄러는 끔\n")
                .append("- 실행 방식: 운영 스케줄러는 Job 이 실패해도 1초 뒤 다시 실행한다. 이를 흉내 내어 발급 큐가 비고 Job 이 COMPLETED 될 때까지 반복 실행한다(최대 50회)\n")
                .append("- 매 테스트 전: 쿠폰·Outbox 테이블, Redis 발급 큐·지연 큐 키, Reader 메모리 버퍼를 비운다\n\n")
                .append("## 지표 정의\n\n")
                .append("- 정상 요청 저장: 저장돼야 할 정상 요청 중 이번 실행들에서 `coupons_coupon` 에 저장된 수 (기존 쿠폰 제외)\n")
                .append("- 유실: Redis 에서 이미 꺼냈는데 저장도, 지연 큐 등록도 되지 못한 정상 요청 수\n")
                .append("- 지연 큐로 미뤄짐: 이번 실행에서 저장되지 못하고 Redis 지연 큐(`coupon:issue:retry`)로 넘어간 수\n")
                .append("- Job 실행 (FAILED): 큐가 빌 때까지 실행한 Job 수와 그중 FAILED 로 끝난 수\n")
                .append("- skip · 롤백: 모든 실행의 StepExecution `skipCount` · `rollbackCount` 합계\n")
                .append("- 중복 발급: `(user_id, promotion_id)` 가 2건 이상인 쌍의 수\n")
                .append("- save() 호출: `CouponRepository.save()` 가 불린 총 횟수 (3-C 만)\n\n");

        for (Scenario s : SCENARIOS) {
            Map<String, Metrics> byColumn = REPORT.getOrDefault(s.id(), Map.of());
            List<String> cols = s.columns().stream().filter(byColumn::containsKey).toList();
            if (cols.isEmpty()) continue;

            List<String> header = new ArrayList<>(List.of("지표"));
            header.addAll(cols);
            TextTable t = new TextTable(header.toArray(String[]::new));
            boolean hasSaveCalls = byColumn.values().stream().anyMatch(m -> m.saveCalls() != null);

            addRow(t, "정상 요청 저장", cols, byColumn, m -> m.saved() + " / " + m.expected());
            addRow(t, "유실", cols, byColumn, m -> String.valueOf(m.lost()));
            addRow(t, "지연 큐로 미뤄짐", cols, byColumn, m -> String.valueOf(m.delayed()));
            addRow(t, "Job 실행 (FAILED)", cols, byColumn, m -> m.runs() + "회 (" + m.failedRuns() + "회)");
            addRow(t, "skip", cols, byColumn, m -> String.valueOf(m.skip()));
            addRow(t, "롤백", cols, byColumn, m -> String.valueOf(m.rollback()));
            addRow(t, "Outbox", cols, byColumn, m -> String.valueOf(m.outbox()));
            addRow(t, "중복 발급", cols, byColumn, m -> String.valueOf(m.duplicates()));
            if (hasSaveCalls) {
                addRow(t, "save() 호출", cols, byColumn,
                        m -> m.saveCalls() == null ? "-" : String.format("%,d", m.saveCalls()));
            }

            md.append("## ").append(s.id()).append(". ").append(s.title()).append("\n\n")
              .append("**목적**: ").append(s.purpose()).append("\n\n")
              .append("**조건**\n\n");
            s.conditions().forEach(c -> md.append("- ").append(c).append('\n'));
            md.append("\n**측정 결과**\n\n").append(t.render()).append('\n');

            // 표 아래: 비교군마다 "비교군 → 개선 후" 로 바뀐 지표만 한 줄씩
            String improvedCol = s.columns().get(s.columns().size() - 1);
            Metrics after = byColumn.get(improvedCol);
            if (after != null) {
                md.append("**개선 결과**\n\n");
                for (String c : s.columns().subList(0, s.columns().size() - 1)) {
                    Metrics before = byColumn.get(c);
                    if (before == null) continue;
                    List<String> changes = new ArrayList<>();
                    addChange(changes, "정상 요청 저장", before.saved(), after.saved(), "건");
                    addChange(changes, "유실", before.lost(), after.lost(), "건");
                    addChange(changes, "지연 큐로 미뤄짐", before.delayed(), after.delayed(), "건");
                    addChange(changes, "FAILED Job", before.failedRuns(), after.failedRuns(), "회");
                    addChange(changes, "skip", before.skip(), after.skip(), "건");
                    addChange(changes, "롤백", before.rollback(), after.rollback(), "회");
                    addChange(changes, "Outbox", before.outbox(), after.outbox(), "건");
                    addChange(changes, "중복 발급", before.duplicates(), after.duplicates(), "건");
                    if (before.saveCalls() != null && after.saveCalls() != null) {
                        addChange(changes, "save() 호출", before.saveCalls(), after.saveCalls(), "회");
                    }
                    md.append("- ").append(c).append(" → ").append(improvedCol).append('\n');
                    if (changes.isEmpty()) {
                        md.append("  - 바뀐 지표 없음\n");
                    } else {
                        changes.forEach(line -> md.append("  - ").append(line).append('\n'));
                    }
                }
                md.append('\n');
            }

            List<String> notes = interpret(s.id(), byColumn);
            if (!notes.isEmpty()) {
                md.append("**해석**\n\n");
                notes.forEach(n -> md.append("- ").append(n).append('\n'));
                md.append('\n');
            }
        }

        var file = ReportFiles.save(ReportFiles.SKIP_RETRY_DIR, "3-skip-unique-retry.md", md.toString());
        log.info("\n{}\n리포트 저장: {}", md, file);
    }

    private static void addRow(TextTable t, String name, List<String> cols, Map<String, Metrics> byColumn,
                               java.util.function.Function<Metrics, String> fmt) {
        List<String> cells = new ArrayList<>(List.of(name));
        for (String c : cols) cells.add(fmt.apply(byColumn.get(c)));
        t.row(cells.toArray(String[]::new));
    }

    /** 바뀐 지표만 "이름: 0건 → 90건 (+90건)" 으로 추가 */
    private static void addChange(List<String> changes, String name, long before, long after, String unit) {
        if (before == after) return;
        changes.add(String.format("%s: %,d%s → %,d%s (%s)", name, before, unit, after, unit,
                ReportFiles.delta(before, after, unit)));
    }

    // ───────────────────────────── 준비 ─────────────────────────────

    @BeforeEach
    void setUp() {
        outboxRepository.deleteAll();
        couponRepository.deleteAll();
        redisTemplate.delete(List.of(
                RedisKey.COUPON_REQUEST_QUEUE_KEY,
                RedisKey.COUPON_ISSUE_RETRY_ZSET_KEY,
                RedisKey.COUPON_ISSUE_RETRY_COUNT_KEY,
                RedisKey.COUPON_ISSUE_DEAD_KEY));
        drainReaderBuffer();
        ensureUniqueConstraint();
    }

    /** Reader 는 singleton 이고 꺼낸 요청을 메모리 버퍼에 들고 있으므로, 이전 테스트가 남긴 버퍼를 비운다 */
    private void drainReaderBuffer() {
        for (int i = 0; i < 1_000; i++) {
            try {
                if (reader.read() == null) return;
            } catch (Exception ignored) {
                // 잘못된 데이터가 남아 있었다면 버리고 계속 비운다
            }
        }
    }

    private void ensureUniqueConstraint() {
        Integer exists = jdbcTemplate.queryForObject("""
                SELECT COUNT(*) FROM information_schema.statistics
                 WHERE table_schema = DATABASE()
                   AND table_name = 'coupons_coupon'
                   AND index_name = 'uk_coupon_user_promotion'
                """, Integer.class);
        if (exists == null || exists == 0) {
            jdbcTemplate.execute("ALTER TABLE coupons_coupon "
                    + "ADD CONSTRAINT uk_coupon_user_promotion UNIQUE (user_id, promotion_id)");
        }
    }

    /** 비교군: 운영 Step 에서 faultTolerant() 이하 설정만 뺀 Step */
    private Job jobWithoutFaultTolerance() {
        return new JobBuilder("couponIssueJobWithoutFaultTolerance", jobRepository)
                .start(new StepBuilder("couponIssueStepWithoutFaultTolerance", jobRepository)
                        .<CouponIssueInput, ProcessedCouponData>chunk(10, transactionManager)
                        .reader(reader)
                        .processor(processor)
                        .writer(writer)
                        .build())
                .build();
    }

    /** 제거한 구성: 현재 운영 Step 에 retry(RetryInfraException) · retryLimit(3) 을 더한 이전 운영 설정 */
    private Job jobWithRetryAndSkip() {
        return new JobBuilder("couponIssueJobRetryAndSkip", jobRepository)
                .start(new StepBuilder("couponIssueStepRetryAndSkip", jobRepository)
                        .<CouponIssueInput, ProcessedCouponData>chunk(10, transactionManager)
                        .reader(reader)
                        .processor(processor)
                        .writer(writer)
                        .faultTolerant()
                        .retry(RetryInfraException.class)
                        .retryLimit(3)
                        .noRetry(SkipDataException.class)
                        .skip(SkipDataException.class)
                        .skip(DataIntegritySkipException.class)
                        .skip(RetryInfraException.class)
                        .skipLimit(30)
                        .listener(couponSkipListener)
                        .noRollback(SkipDataException.class)
                        .build())
                .build();
    }

    // ───────────────────────────── 시나리오 데이터 ─────────────────────────────

    /** 3-C: 정상 요청 100건 (user 1~100). chunk 마다 5번째 user(5, 15, ..., 95) 가 일시적 DB 오류 대상 */
    private static final Set<Long> TRANSIENT_FAULT_USERS =
            java.util.stream.LongStream.rangeClosed(0, 9).map(c -> c * 10 + 5).boxed().collect(Collectors.toSet());
    private static final int FAILS_BEFORE_SUCCESS = 2; // 처음 2번은 실패, 3번째 시도에 성공

    private void pushNormalRequests() {
        List<String> requests = new ArrayList<>();
        for (long u = 1; u <= TOTAL_REQUESTS; u++) requests.add(u + ":" + PROMOTION_ID);
        redisTemplate.opsForList().rightPushAll(RedisKey.COUPON_REQUEST_QUEUE_KEY, requests);
    }

    /**
     * 대상 user 의 save() 는 처음 FAILS_BEFORE_SUCCESS 번 DB 연결 오류를 던지고, 그 다음부터 실제로 저장한다.
     * Writer 는 이를 RetryInfraException 으로 바꾼다. 전체 save() 호출 수를 돌려받을 카운터를 반환한다.
     */
    private AtomicInteger injectTransientDbErrors() {
        Map<Long, AtomicInteger> attempts = new ConcurrentHashMap<>();
        AtomicInteger totalSaveCalls = new AtomicInteger();
        // Spring Data repository 는 인터페이스 프록시라 callRealMethod() 가 안 된다.
        // spy 의 기본 동작(실제 빈으로 위임)을 그대로 호출한다.
        org.mockito.stubbing.Answer<?> delegateToRealBean =
                org.mockito.Mockito.mockingDetails(couponRepository).getMockCreationSettings().getDefaultAnswer();
        doAnswer(invocation -> {
            totalSaveCalls.incrementAndGet();
            Coupon coupon = invocation.getArgument(0);
            if (TRANSIENT_FAULT_USERS.contains(coupon.getUserId())
                    && attempts.computeIfAbsent(coupon.getUserId(), k -> new AtomicInteger()).incrementAndGet()
                       <= FAILS_BEFORE_SUCCESS) {
                throw new DataAccessResourceFailureException("일시적 DB 연결 오류 (테스트 주입)");
            }
            return delegateToRealBean.answer(invocation);
        }).when(couponRepository).save(any(Coupon.class));
        return totalSaveCalls;
    }

    private long delayedRetryCount() {
        Long n = redisTemplate.opsForZSet().size(RedisKey.COUPON_ISSUE_RETRY_ZSET_KEY);
        return n == null ? 0 : n;
    }

    /** 3-A: chunk 10건마다 정상 9건 + 잘못된 1건 (포맷 오류 5건, 비즈니스 오류 5건). 정상 user 1~90 */
    private void pushRequestsWithBadData() {
        List<String> requests = new ArrayList<>();
        long userId = 1;
        for (int chunk = 0; chunk < 10; chunk++) {
            for (int i = 0; i < 9; i++) requests.add((userId++) + ":" + PROMOTION_ID);
            requests.add(chunk < 5
                    ? "invalid-format-" + chunk               // Reader: 콜론 없음 → SkipDataException(INVALID_FORMAT)
                    : "user" + chunk + ":" + PROMOTION_ID);   // Processor: 숫자 아님 → SkipDataException(BUSINESS_RULE)
        }
        assertThat(requests).hasSize(TOTAL_REQUESTS);
        redisTemplate.opsForList().rightPushAll(RedisKey.COUPON_REQUEST_QUEUE_KEY, requests);
    }

    /** 3-B: 기존 쿠폰 10건(user 1~10) + 신규 요청 100건 (chunk 마다 신규 9건 + 이미 발급된 user 1건) */
    private void seedExistingAndPushRequestsWithDuplicates() {
        for (long u = 1; u <= 10; u++) {
            couponRepository.save(Coupon.builder()
                    .userId(u).promotionId(PROMOTION_ID)
                    .code("EXISTING-" + u).eventType(EventType.ISSUED_EVENT)
                    .build());
        }
        List<String> requests = new ArrayList<>();
        long newUser = 11;
        for (int chunk = 0; chunk < 10; chunk++) {
            for (int i = 0; i < 9; i++) requests.add((newUser++) + ":" + PROMOTION_ID);
            requests.add((chunk + 1) + ":" + PROMOTION_ID);
        }
        assertThat(requests).hasSize(TOTAL_REQUESTS);
        redisTemplate.opsForList().rightPushAll(RedisKey.COUPON_REQUEST_QUEUE_KEY, requests);
    }

    // ───────────────────────────── 실행 / 측정 ─────────────────────────────

    /** 운영 스케줄러처럼, 발급 큐가 비고 Job 이 COMPLETED 될 때까지 다시 실행한다 */
    private RunResult runUntilQueueDrained(String label, Job job) throws Exception {
        List<JobExecution> executions = new ArrayList<>();
        for (int i = 0; i < MAX_RUNS; i++) {
            JobExecution execution = jobLauncher.run(job, new JobParametersBuilder()
                    .addLong("run.id", System.nanoTime())
                    .toJobParameters());
            executions.add(execution);
            if (execution.getStatus() == BatchStatus.COMPLETED && queueSize() == 0) break;
        }
        return RunResult.of(label, executions, couponRepository.count(), outboxRepository.count(),
                duplicatePairs(), savedUserIds());
    }

    private long queueSize() {
        Long n = redisTemplate.opsForList().size(RedisKey.COUPON_REQUEST_QUEUE_KEY);
        return n == null ? 0 : n;
    }

    private long duplicatePairs() {
        Long n = jdbcTemplate.queryForObject("""
                SELECT COUNT(*) FROM (
                    SELECT user_id, promotion_id FROM coupons_coupon
                     GROUP BY user_id, promotion_id HAVING COUNT(*) > 1
                ) d
                """, Long.class);
        return n == null ? 0 : n;
    }

    private Set<Long> savedUserIds() {
        return couponRepository.findAll().stream().map(Coupon::getUserId).collect(Collectors.toSet());
    }

    record RunResult(String label, int runs, int failedRuns, long skip, long rollback,
                     long coupons, long outbox, long duplicates, Set<Long> userIds, BatchStatus lastStatus) {

        static RunResult of(String label, List<JobExecution> executions, long coupons, long outbox,
                            long duplicates, Set<Long> userIds) {
            int failed = (int) executions.stream().filter(e -> e.getStatus() == BatchStatus.FAILED).count();
            List<StepExecution> steps = executions.stream()
                    .flatMap(e -> e.getStepExecutions().stream()).toList();
            long skip = steps.stream().mapToLong(StepExecution::getSkipCount).sum();
            long rollback = steps.stream().mapToLong(StepExecution::getRollbackCount).sum();
            BatchStatus last = executions.get(executions.size() - 1).getStatus();
            return new RunResult(label, executions.size(), failed, skip, rollback,
                    coupons, outbox, duplicates, userIds, last);
        }

        /** 저장돼야 했는데 저장되지 못한 정상 요청 수 */
        long lost(long expectedSaved, long alreadyExisting) {
            return expectedSaved - (coupons - alreadyExisting);
        }

        String line(long expectedSaved, long alreadyExisting) {
            return String.format(
                    "%s | Job 실행 %d회 (FAILED %d회) | 저장 %d / %d | 유실 %d | skip %d | 롤백 %d | Outbox %d | 중복 발급 %d",
                    label, runs, failedRuns, coupons - alreadyExisting, expectedSaved,
                    lost(expectedSaved, alreadyExisting), skip, rollback, outbox, duplicates);
        }
    }

    // ───────────────────────────── 3-A ─────────────────────────────

    @Nested
    @DisplayName("A. SkipDataException (전체 100 · 정상 90 · 잘못된 10)")
    class SkipDataExceptionCase {

        @Test
        @DisplayName("개선 후(skip): 정상 90건 저장 · 잘못된 10건 skip · Outbox 90 · 롤백 0 · Job 1회 COMPLETED")
        void withSkip() throws Exception {
            pushRequestsWithBadData();

            RunResult r = runUntilQueueDrained("[3-A 개선 후]", couponIssueJob);
            log.info(r.line(90, 0));
            record("3-A", IMPROVED, metrics(r, 90, 0, null));

            assertThat(r.runs()).isEqualTo(1);
            assertThat(r.failedRuns()).isZero();
            assertThat(r.lastStatus()).isEqualTo(BatchStatus.COMPLETED);
            assertThat(r.coupons()).isEqualTo(90);
            assertThat(r.lost(90, 0)).isZero();
            assertThat(r.skip()).isEqualTo(10);
            assertThat(r.rollback()).isZero();
            assertThat(r.outbox()).isEqualTo(90);
            assertThat(r.userIds()).hasSize(90).allMatch(id -> id >= 1 && id <= 90);
        }

        @Test
        @DisplayName("비교군(skip 없음): 잘못된 1건마다 chunk 전체가 실패 → 같은 chunk 의 정상 9건까지 유실")
        void withoutSkip() throws Exception {
            pushRequestsWithBadData();

            RunResult r = runUntilQueueDrained("[3-A 비교군]", jobWithoutFaultTolerance());
            log.info(r.line(90, 0));
            record("3-A", NONE, metrics(r, 90, 0, null));

            // 모든 chunk 에 잘못된 데이터가 1건씩 있으므로 chunk 10개가 모두 실패한다.
            // 이미 Redis 에서 꺼낸 정상 요청은 다음 실행에서 다시 읽을 수 없다.
            assertThat(r.failedRuns()).isEqualTo(10);
            assertThat(r.coupons()).isZero();
            assertThat(r.lost(90, 0)).isEqualTo(90);
            assertThat(r.outbox()).isZero();
            assertThat(queueSize()).isZero();
        }
    }

    // ───────────────────────────── 3-B ─────────────────────────────

    @Nested
    @DisplayName("B. UNIQUE 제약조건 위반 (기존 10 · 신규 요청 100 · 중복 10)")
    class UniqueViolationCase {

        @Test
        @DisplayName("개선 후(skip): 신규 90건 저장 · 중복 10건 skip · Outbox 90 · 중복 발급 0 · Job 1회 COMPLETED")
        void withSkip() throws Exception {
            seedExistingAndPushRequestsWithDuplicates();

            RunResult r = runUntilQueueDrained("[3-B 개선 후]", couponIssueJob);
            log.info(r.line(90, 10));
            record("3-B", IMPROVED, metrics(r, 90, 10, null));

            assertThat(r.runs()).isEqualTo(1);
            assertThat(r.failedRuns()).isZero();
            assertThat(r.lastStatus()).isEqualTo(BatchStatus.COMPLETED);
            assertThat(r.coupons()).isEqualTo(100);    // 기존 10 + 신규 90
            assertThat(r.lost(90, 10)).isZero();
            assertThat(r.skip()).isEqualTo(10);
            assertThat(r.rollback()).isPositive();     // chunk 가 롤백됐지만 scan 으로 정상 건 보존
            assertThat(r.outbox()).isEqualTo(90);
            assertThat(r.duplicates()).isZero();
            assertThat(r.userIds()).hasSize(100).allMatch(id -> id >= 1 && id <= 100);
        }

        @Test
        @DisplayName("비교군(skip 없음): 중복 1건마다 chunk 전체가 롤백 → 신규 9건까지 유실")
        void withoutSkip() throws Exception {
            seedExistingAndPushRequestsWithDuplicates();

            RunResult r = runUntilQueueDrained("[3-B 비교군]", jobWithoutFaultTolerance());
            log.info(r.line(90, 10));
            record("3-B", NONE, metrics(r, 90, 10, null));

            assertThat(r.failedRuns()).isEqualTo(10);
            assertThat(r.coupons()).isEqualTo(10);     // 기존 10건만 남고 신규는 0건
            assertThat(r.lost(90, 10)).isEqualTo(90);
            assertThat(r.outbox()).isZero();
            assertThat(r.duplicates()).isZero();       // 중복은 DB 제약이 막지만, 대가로 정상 건이 사라진다
            assertThat(queueSize()).isZero();
        }
    }

    // ───────────────────────────── 3-C ─────────────────────────────

    @Nested
    @DisplayName("C. 일시적 DB 오류 (정상 100 · chunk 마다 1건이 2번 실패 후 3번째 성공)")
    class TransientDbErrorCase {

        private String line(RunResult r, int saveCalls) {
            return String.format("%s | 즉시 저장 %d / 100 | 지연 큐 대기 %d | 유실 %d | save() 호출 %d회",
                    r.label(), r.coupons(), delayedRetryCount(),
                    100 - r.coupons() - delayedRetryCount(), saveCalls)
                    + String.format(" | Job 실행 %d회 (FAILED %d회) | skip %d | 롤백 %d | Outbox %d",
                    r.runs(), r.failedRuns(), r.skip(), r.rollback(), r.outbox());
        }

        @Test
        @DisplayName("제거한 구성(retry + skip): 3번째 시도에서 모두 복구 → 100건 즉시 저장 · skip 0 · 지연 큐 0 (오류가 계속되면 유실 — real-db-outage.md B)")
        void withRetryAndSkip() throws Exception {
            pushNormalRequests();
            AtomicInteger saveCalls = injectTransientDbErrors();

            RunResult r = runUntilQueueDrained("[3-C 제거한 구성 retry+skip]", jobWithRetryAndSkip());
            log.info(line(r, saveCalls.get()));
            record("3-C", C_RETRY, metrics(r, 100, 0, saveCalls.get()));

            assertThat(r.runs()).isEqualTo(1);
            assertThat(r.failedRuns()).isZero();
            assertThat(r.coupons()).isEqualTo(100);    // 모두 그 자리에서 복구
            assertThat(r.skip()).isZero();             // retry 로 해결되어 skip 까지 가지 않음
            assertThat(delayedRetryCount()).isZero();  // 지연 큐로 넘어간 건 없음
            assertThat(r.rollback()).isEqualTo(20);    // chunk 10개 × 실패 2번
            assertThat(r.outbox()).isEqualTo(100);
            assertThat(r.duplicates()).isZero();
        }

        @Test
        @DisplayName("현재 운영(skip만): scan 에서 한 번 더 써도 실패 → 10건 skip 후 지연 큐로 미뤄짐 (유실 0, 1분 뒤 재처리)")
        void withSkipOnly() throws Exception {
            pushNormalRequests();
            AtomicInteger saveCalls = injectTransientDbErrors();

            RunResult r = runUntilQueueDrained("[3-C 현재 운영 skip만]", couponIssueJob);
            log.info(line(r, saveCalls.get()));
            record("3-C", C_SKIP_ONLY, metrics(r, 100, 0, saveCalls.get()));

            assertThat(r.runs()).isEqualTo(1);
            assertThat(r.failedRuns()).isZero();
            assertThat(r.coupons()).isEqualTo(90);     // 일시적 오류 건은 이번 실행에서 저장되지 못함
            assertThat(r.skip()).isEqualTo(10);
            assertThat(delayedRetryCount()).isEqualTo(10); // 유실은 아니지만 최소 1분 뒤에야 다시 처리
            assertThat(r.outbox()).isEqualTo(90);
            assertThat(r.duplicates()).isZero();
        }

        @Test
        @DisplayName("비교군 ①(fault-tolerant 없음): 일시적 오류 1건마다 chunk 전체 실패 → 100건 모두 유실")
        void withoutFaultTolerance() throws Exception {
            pushNormalRequests();
            AtomicInteger saveCalls = injectTransientDbErrors();

            RunResult r = runUntilQueueDrained("[3-C 비교군① 없음]", jobWithoutFaultTolerance());
            log.info(line(r, saveCalls.get()));
            record("3-C", C_NONE, metrics(r, 100, 0, saveCalls.get()));

            assertThat(r.failedRuns()).isEqualTo(10);
            assertThat(r.coupons()).isZero();
            assertThat(delayedRetryCount()).isZero();  // 리스너도 없으니 재처리 대상으로도 남지 않음
            assertThat(r.outbox()).isZero();
            assertThat(queueSize()).isZero();          // Redis 에서는 이미 꺼냄 → 100건 유실
        }
    }
}

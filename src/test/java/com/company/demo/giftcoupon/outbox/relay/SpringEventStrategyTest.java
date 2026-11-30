package com.company.demo.giftcoupon.outbox.relay;

import com.company.demo.common.client.CustomKafkaProducer;
import com.company.demo.giftcoupon.batch.CouponIssueInput;
import com.company.demo.giftcoupon.batch.CouponIssueProcessor;
import com.company.demo.giftcoupon.batch.CouponIssuedWriter;
import com.company.demo.giftcoupon.batch.CouponIssuePersister;
import com.company.demo.giftcoupon.batch.ProcessedCouponData;
import com.company.demo.giftcoupon.domain.repository.CouponRepository;
import com.company.demo.giftcoupon.outbox.domain.repository.CouponIssuanceOutboxRepository;
import com.company.demo.giftcoupon.outbox.recorder.CouponExternalEventRecorder;
import com.company.demo.giftcoupon.service.CouponIssueService;
import com.google.firebase.FirebaseApp;
import com.google.firebase.messaging.FirebaseMessaging;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.batch.item.Chunk;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.annotation.Import;
import org.springframework.mail.javamail.JavaMailSender;
import org.springframework.test.context.bean.override.mockito.MockitoBean;
import org.springframework.test.context.ActiveProfiles;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;

import javax.sql.DataSource;
import java.sql.*;
import java.util.*;
import java.util.concurrent.*;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * 전략 B (현재 구조 — Spring Event): Writer + afterCommit batch UPDATE
 *
 * datasource-proxy로 이 테스트가 보낸 쿼리만 정확히 카운팅한다.
 */
@SpringBootTest
@ActiveProfiles("test")
@Import(QueryCounterConfig.class)
@DisplayName("전략 B (Spring Event): 쿼리 수 + 30초 타임라인 (datasource-proxy)")
class SpringEventStrategyTest {

    @Autowired CouponRepository couponRepository;
    @Autowired CouponIssuanceOutboxRepository outboxRepository;
    @Autowired CouponExternalEventRecorder eventRecorder;
    @Autowired PlatformTransactionManager txManager;
    @Autowired CouponIssueService couponIssueService;
    @Autowired DataSource dataSource;
    @Autowired QueryCounter queryCounter;

    @MockitoBean CustomKafkaProducer kafkaProducer;
    @MockitoBean JavaMailSender javaMailSender;
    // serviceAccountKey.json 없이 컨텍스트를 띄우기 위해 Firebase 빈 대체
    @MockitoBean FirebaseApp firebaseApp;
    @MockitoBean FirebaseMessaging firebaseMessaging;

    static final int TOTAL = 100;
    static final int CHUNK = 10;
    static final int OBSERVE_SECONDS = 30;

    @BeforeEach
    void setUp() {
        outboxRepository.deleteAll();
        couponRepository.deleteAll();

        TransactionTemplate tx = new TransactionTemplate(txManager);
        for (int w = 0; w < 3; w++) {
            tx.executeWithoutResult(status -> {
                for (int i = 1; i <= CHUNK; i++) {
                    couponRepository.save(couponIssueService.issueCoupon(String.valueOf(i), "1"));
                }
            });
            couponRepository.deleteAll();
            outboxRepository.deleteAll();
        }

        queryCounter.reset();
    }

    @Test
    @DisplayName("Spring Event: 100건 처리 + 30초 idle — 쿼리 수 타임라인")
    void springEvent_30sec_observe() throws Exception {
        CouponIssueProcessor processor = new CouponIssueProcessor(couponIssueService);
        CouponIssuedWriter writer = new CouponIssuedWriter(new CouponIssuePersister(couponRepository, eventRecorder), event -> {});
        TransactionTemplate tx = new TransactionTemplate(txManager);

        // 1초마다 스냅샷 기록
        ScheduledExecutorService scheduler = Executors.newSingleThreadScheduledExecutor();
        scheduler.scheduleAtFixedRate(queryCounter::snapshot, 0, 1, TimeUnit.SECONDS);

        // ═══ Phase 1: 100건 처리 (Writer + afterCommit batch UPDATE) ═══
        for (int c = 0; c < TOTAL / CHUNK; c++) {
            final int chunkIdx = c;

            tx.executeWithoutResult(status -> {
                try {
                    List<ProcessedCouponData> items = new ArrayList<>();
                    for (int i = 0; i < CHUNK; i++) {
                        int idx = chunkIdx * CHUNK + i + 1;
                        items.add(processor.process(new CouponIssueInput(String.valueOf(idx), "1")));
                    }
                    writer.write(new Chunk<>(items));
                } catch (Exception e) {
                    throw new RuntimeException(e);
                }
            });

            // afterCommit: batch markPublishedByEventIds
            try (Connection conn = dataSource.getConnection()) {
                List<String> unpublishedIds = getUnpublishedEventIds(conn, CHUNK);
                if (!unpublishedIds.isEmpty()) {
                    new TransactionTemplate(txManager).executeWithoutResult(status ->
                            outboxRepository.markPublishedByEventIds(unpublishedIds));
                }
            }
        }

        int queriesAfterProcessing = queryCounter.getTotalCount();

        // ═══ Phase 2: 30초까지 idle (polling 없음) ═══
        long startTime = System.currentTimeMillis();
        while ((System.currentTimeMillis() - startTime) < OBSERVE_SECONDS * 1000L) {
            Thread.sleep(1000);
            // Spring Event 방식: 아무것도 안 함
        }

        scheduler.shutdown();
        scheduler.awaitTermination(2, TimeUnit.SECONDS);
        queryCounter.snapshot();

        int queriesAfterIdle = queryCounter.getTotalCount();
        int idleQueries = queriesAfterIdle - queriesAfterProcessing;

        // ── 결과 출력 ──
        System.out.println();
        System.out.println("=== 전략 B (Spring Event) — datasource-proxy 실측 ===");
        System.out.println();
        queryCounter.print();
        System.out.println("처리 완료 시점 쿼리: " + queriesAfterProcessing + "회");
        System.out.println("30초 idle 후 쿼리:  " + queriesAfterIdle + "회");
        System.out.println("idle 구간 추가 쿼리: " + idleQueries + "회  ← polling 없으니 0");
        System.out.println();

        assertThat(couponRepository.count()).isEqualTo(TOTAL);
        // idle 구간에서 쿼리 거의 없음 — polling(30회+)과의 핵심 차이
        // HikariCP 헬스체크 등으로 소량 발생 가능 (30초에 3회 이내)
        assertThat(idleQueries).isLessThanOrEqualTo(5);
    }

    private List<String> getUnpublishedEventIds(Connection conn, int limit) throws SQLException {
        List<String> ids = new ArrayList<>();
        try (PreparedStatement ps = conn.prepareStatement(
                "SELECT event_id FROM coupon_issuance_outbox_event WHERE is_published = FALSE ORDER BY created_at LIMIT ?")) {
            ps.setInt(1, limit);
            ResultSet rs = ps.executeQuery();
            while (rs.next()) ids.add(rs.getString(1));
        }
        return ids;
    }
}

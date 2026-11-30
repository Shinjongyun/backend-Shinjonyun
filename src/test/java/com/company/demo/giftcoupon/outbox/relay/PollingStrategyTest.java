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
 * 전략 A (polling 방식): Writer INSERT만 + 1초마다 Poller가 batch SELECT/UPDATE
 *
 * datasource-proxy로 이 테스트가 보낸 쿼리만 정확히 카운팅한다.
 */
@SpringBootTest
@ActiveProfiles("test")
@Import(QueryCounterConfig.class)
@DisplayName("전략 A (polling): 쿼리 수 + 30초 타임라인 (datasource-proxy)")
class PollingStrategyTest {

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

        // 워밍업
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

        // 카운터 초기화
        queryCounter.reset();
    }

    @Test
    @DisplayName("polling: 100건 처리 + 30초 idle polling — 쿼리 수 타임라인")
    void polling_30sec_observe() throws Exception {
        CouponIssueProcessor processor = new CouponIssueProcessor(couponIssueService);
        CouponIssuedWriter writer = new CouponIssuedWriter(new CouponIssuePersister(couponRepository, eventRecorder), event -> {});
        TransactionTemplate tx = new TransactionTemplate(txManager);

        // 1초마다 스냅샷 기록
        ScheduledExecutorService scheduler = Executors.newSingleThreadScheduledExecutor();
        scheduler.scheduleAtFixedRate(queryCounter::snapshot, 0, 1, TimeUnit.SECONDS);

        // ═══ Phase 1: 100건 처리 (Writer INSERT만) ═══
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
        }

        // ═══ Phase 2: Poller — 미발행 건 처리 + idle polling (30초까지) ═══
        try (Connection conn = dataSource.getConnection()) {
            // 미발행 건 처리
            int remaining = TOTAL;
            while (remaining > 0) {
                List<Long> ids = new ArrayList<>();
                try (PreparedStatement ps = conn.prepareStatement(
                        "SELECT outbox_id FROM coupon_issuance_outbox_event WHERE is_published = FALSE ORDER BY created_at LIMIT ?")) {
                    ps.setInt(1, CHUNK);
                    ResultSet rs = ps.executeQuery();
                    while (rs.next()) ids.add(rs.getLong(1));
                }
                if (ids.isEmpty()) break;

                StringBuilder sb = new StringBuilder(
                        "UPDATE coupon_issuance_outbox_event SET is_published = TRUE WHERE outbox_id IN (");
                for (int i = 0; i < ids.size(); i++) {
                    if (i > 0) sb.append(",");
                    sb.append(ids.get(i));
                }
                sb.append(")");
                conn.createStatement().executeUpdate(sb.toString());
                remaining -= ids.size();
            }

            // idle polling: 30초까지 1초마다 빈 SELECT
            long startTime = queryCounter.getTimeline().isEmpty() ? System.currentTimeMillis()
                    : System.currentTimeMillis();
            while ((System.currentTimeMillis() - startTime) < OBSERVE_SECONDS * 1000L) {
                Thread.sleep(1000);
                try (PreparedStatement ps = conn.prepareStatement(
                        "SELECT outbox_id FROM coupon_issuance_outbox_event WHERE is_published = FALSE ORDER BY created_at LIMIT ?")) {
                    ps.setInt(1, CHUNK);
                    ps.executeQuery();
                }
            }
        }

        scheduler.shutdown();
        scheduler.awaitTermination(2, TimeUnit.SECONDS);
        queryCounter.snapshot(); // 마지막 스냅샷

        // ── 결과 출력 ──
        System.out.println();
        System.out.println("=== 전략 A (polling) — datasource-proxy 실측 ===");
        System.out.println();
        queryCounter.print();

        assertThat(couponRepository.count()).isEqualTo(TOTAL);
        // idle polling이 SELECT를 누적시킨다
        assertThat(queryCounter.getSelectCount()).isGreaterThan(TOTAL / CHUNK + OBSERVE_SECONDS);
    }
}

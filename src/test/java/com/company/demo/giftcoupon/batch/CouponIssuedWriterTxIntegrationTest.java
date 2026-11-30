package com.company.demo.giftcoupon.batch;

import com.company.demo.common.client.CustomKafkaProducer;
import com.company.demo.common.constant.EventType;
import com.company.demo.giftcoupon.batch.exception.RetryInfraException;
import com.company.demo.giftcoupon.domain.entity.Coupon;
import com.company.demo.giftcoupon.domain.repository.CouponRepository;
import com.company.demo.giftcoupon.outbox.domain.event.CouponIssuedEvent;
import com.company.demo.giftcoupon.outbox.domain.repository.CouponIssuanceOutboxRepository;
import com.google.firebase.FirebaseApp;
import com.google.firebase.messaging.FirebaseMessaging;
import jakarta.persistence.EntityManagerFactory;
import lombok.extern.slf4j.Slf4j;
import org.hibernate.SessionFactory;
import org.hibernate.stat.Statistics;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.batch.item.Chunk;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.dao.DataAccessResourceFailureException;
import org.springframework.mail.javamail.JavaMailSender;
import org.springframework.test.context.ActiveProfiles;
import org.springframework.test.context.TestPropertySource;
import org.springframework.test.context.bean.override.mockito.MockitoBean;
import org.springframework.test.context.bean.override.mockito.MockitoSpyBean;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;

import java.util.ArrayList;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.argThat;
import static org.mockito.Mockito.doThrow;

/**
 * writer 가 호출될 때 coupon insert 와 outbox insert 가 실제로 같은 TX 로 묶여서
 * commit/rollback 되는지를 MySQL 에 대고 검증한다.
 *
 * 사전 조건: docker-compose.test.yml 의 MySQL(localhost:3307, db=outbox, root/4922677) 이
 *           실행 중이어야 한다. (docker compose -f docker-compose.test.yml up -d --wait)
 */
@Slf4j
@SpringBootTest
@ActiveProfiles("test")
@TestPropertySource(properties = {
        // Kafka broker (localhost:9092) 안 띄우고 테스트 하므로 consumer 연결 재시도 WARN 로그 조용히.
        // (실제 consumer 는 여전히 실행 중이며 이 테스트 동작에는 영향 없음)
        "logging.level.org.apache.kafka=ERROR",
        "logging.level.org.springframework.kafka=ERROR",
        // 지연 큐 → 발급 큐 이동 스케줄러 끔 (캐시된 컨텍스트가 다른 테스트의 Redis 지연 큐를 옮기지 않도록)
        "coupon.issue-retry.enabled=false"
})
@DisplayName("CouponIssuedWriter → MySQL 실제 TX 검증 (coupon + outbox atomic)")
class CouponIssuedWriterTxIntegrationTest {

    @Autowired private CouponIssuedWriter writer;
    @Autowired private CouponIssuanceOutboxRepository outboxRepository;
    @Autowired private PlatformTransactionManager txManager;
    @Autowired private EntityManagerFactory emf;

    // 외부 인프라 차단 (kafka / mail)
    @MockitoBean private CustomKafkaProducer kafkaProducer;
    @MockitoBean private JavaMailSender javaMailSender;
    // serviceAccountKey.json 없이 컨텍스트를 띄우기 위해 Firebase 빈 대체
    @MockitoBean private FirebaseApp firebaseApp;
    @MockitoBean private FirebaseMessaging firebaseMessaging;
    // 1초 발급 스케줄러 차단. 실제 빈이 뜨면 이 컨텍스트가 캐시된 동안 다른 테스트의 Redis 발급 큐를 가져간다
    @MockitoBean private CouponRequestJobScheduler couponRequestJobScheduler;

    // 특정 userId 의 save() 만 실패시키기 위해 spy. 나머지 save 는 real method 로 위임되어 MySQL 에 insert.
    @MockitoSpyBean private CouponRepository couponRepository;

    @BeforeEach
    void cleanDatabase() {
        outboxRepository.deleteAll();
        couponRepository.deleteAll();
    }

    @Test
    @DisplayName("Transaction commit 후 coupon 5건, outbox 5건 동시에 남는다")
    void whenSuccess_bothTablesCommitted() {
        List<ProcessedCouponData> items = buildItems(1, 5);
        TransactionTemplate tx = new TransactionTemplate(txManager);

        tx.executeWithoutResult(status -> writer.write(new Chunk<>(items)));

        assertThat(couponRepository.count()).as("coupon insert 5건").isEqualTo(5);
        assertThat(outboxRepository.count()).as("outbox insert 5건").isEqualTo(5);
    }

    @Test
    @DisplayName("3번째 item 에서 DB 오류가 나서 Transaction rollback이 일어남")
    void whenThirdItemFails_bothTablesRolledBackTogether() {
        // Hibernate Statistics 로 INSERT 가 실제 DB 로 발행되었는지까지 검증.
        // (Coupon / OutboxEvent 둘 다 IDENTITY 전략 → save() 시점에 즉시 INSERT 발행)
        Statistics stats = emf.unwrap(SessionFactory.class).getStatistics();
        stats.setStatisticsEnabled(true);
        stats.clear();

        // userId=3 의 save 에서만 DataAccessResourceFailureException 발생
        // → writer 가 RetryInfraException 으로 래핑해 위로 throw → TX rollback
        doThrow(new DataAccessResourceFailureException("simulated connection loss on userId=3"))
                .when(couponRepository)
                .save(argThat((Coupon c) -> c != null && Long.valueOf(3L).equals(c.getUserId())));

        List<ProcessedCouponData> items = buildItems(1, 10);
        TransactionTemplate tx = new TransactionTemplate(txManager);

        assertThatThrownBy(() ->
                tx.executeWithoutResult(status -> writer.write(new Chunk<>(items)))
        ).isInstanceOf(RetryInfraException.class);

        // ─── 핵심 검증 ───
        // 1) INSERT 가 실제로 DB 로 발행되었음을 Statistics 로 증명
        //    item 1,2 → Coupon 2건 + Outbox 2건 = 4건 INSERT 발행
        //    (이게 0 이면 JPA write-behind 로 아예 안 나간 것 → rollback 검증 무의미)
        long insertIssued = stats.getEntityInsertCount();
        long couponLeft = couponRepository.count();
        long outboxLeft = outboxRepository.count();

        assertThat(insertIssued)
                .as("item 1,2 의 Coupon+Outbox INSERT 4건이 실제 DB 로 발행되어야 한다")
                .isEqualTo(4L);

        // 2) 발행된 INSERT 가 rollback 으로 모두 사라졌음을 별도 TX 의 count 로 증명
        //    → 'INSERT 는 DB 에 나갔지만 커밋되지 않았다' 가 확정됨
        assertThat(couponLeft)
                .as("3번째 실패 시 앞 2건의 coupon 도 rollback 되어 0건")
                .isZero();
        assertThat(outboxLeft)
                .as("3번째 실패 시 앞 2건의 outbox 도 rollback 되어 0건")
                .isZero();

        // ─── 최종 결과: 롤백이 진짜로 일어났는지 한 줄로 확인 ───
        boolean rolledBack = insertIssued >= 4 && couponLeft == 0 && outboxLeft == 0;
        log.info("[ROLLBACK 확인] {} (INSERT 발행={}건, DB 잔존 coupon={}건 / outbox={}건)",
                rolledBack ? "성공 - 모든 INSERT 가 되돌려짐" : "실패",
                insertIssued, couponLeft, outboxLeft);
    }

    private List<ProcessedCouponData> buildItems(long fromUserId, long toUserIdInclusive) {
        List<ProcessedCouponData> list = new ArrayList<>();
        for (long userId = fromUserId; userId <= toUserIdInclusive; userId++) {
            Coupon coupon = Coupon.builder()
                    .userId(userId)
                    .promotionId(100L)
                    .code("TEST-" + userId)
                    .eventType(EventType.ISSUED_EVENT)
                    .build();
            CouponIssuedEvent event = CouponIssuedEvent.of(EventType.ISSUED_EVENT);
            list.add(ProcessedCouponData.builder().coupon(coupon).event(event).build());
        }
        return list;
    }
}

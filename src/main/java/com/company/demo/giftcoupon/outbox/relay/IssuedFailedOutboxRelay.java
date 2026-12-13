package com.company.demo.giftcoupon.outbox.relay;

import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.stereotype.Component;

/**
 * Spring Event(After Commit)에서 전송 실패/누락된 것만 회수하는 경량 릴레이.
 * - NEW(방금 생성)는 건드리지 않고,
 * - created_at이 임계시간(threshold)보다 이전인 미발행 레코드만 재시도.
 *
 * 트랜잭션 단위(1건)는 IssuedFailedOutboxRelayWorker 에 있다.
 * 같은 클래스 안에서 @Transactional 메서드를 호출하면 프록시를 거치지 않아 트랜잭션이 적용되지 않기 때문.
 */
@Slf4j
@Component
@RequiredArgsConstructor
/** coupon.issuer.enabled=false 인 인스턴스(Kafka consumer 전용)에서는 뜨지 않는다. */
@ConditionalOnProperty(name = "coupon.issuer.enabled", havingValue = "true", matchIfMissing = true)
public class IssuedFailedOutboxRelay {

    private final IssuedFailedOutboxRelayWorker worker;

    // 한 번에 최대 몇 건까지 재전송 시도할지 (튜닝 포인트)
    private static final int MAX_RETRY_PER_RUN = 100;

    @Scheduled(fixedDelayString = "${outbox.relay.fixed-delay-ms:10000}") // 기본 10초
    public void relayMany() {
        int published = 0;
        for (int i = 0; i < MAX_RETRY_PER_RUN; i++) {
            IssuedFailedOutboxRelayWorker.Result result = worker.relayOne(); // 매번 새 트랜잭션
            if (result == IssuedFailedOutboxRelayWorker.Result.NONE) {
                break; // 더 이상 처리할 이벤트 없음
            }
            if (result == IssuedFailedOutboxRelayWorker.Result.FAILED) {
                // 실패한 행은 published=false 그대로라 바로 다시 조회된다.
                // 계속 돌면 같은 건만 100번 재시도하게 되므로(Kafka 장애 시 특히) 이번 주기는 멈춘다.
                break;
            }
            published++;
        }
        log.info("이번 주기에서 outbox 재전송 {}건 성공", published);
    }
}

package com.company.demo.giftcoupon.outbox.relay;

import com.company.demo.common.client.CustomKafkaProducer;
import com.company.demo.giftcoupon.outbox.domain.entity.CouponIssuanceOutboxEvent;
import com.company.demo.giftcoupon.outbox.domain.event.CouponIssuedPayload;
import com.company.demo.giftcoupon.outbox.domain.event.DomainEventEnvelope;
import com.company.demo.giftcoupon.outbox.domain.repository.CouponIssuanceOutboxRepository;
import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Component;
import org.springframework.transaction.annotation.Transactional;

import java.time.Duration;
import java.time.LocalDateTime;

/**
 * outbox 1건 재전송의 트랜잭션 단위.
 * IssuedFailedOutboxRelay(다른 빈)에서 호출되므로 프록시를 거쳐 @Transactional 이 실제로 적용된다.
 *
 * 한 트랜잭션 안에서: 행 잠금(FOR UPDATE SKIP LOCKED) → Kafka 전송 → markPublished(dirty checking) → 커밋
 * 잠금이 커밋까지 유지되므로 다른 인스턴스가 같은 행을 동시에 보내지 않는다.
 */
@Slf4j
@Component
@RequiredArgsConstructor
public class IssuedFailedOutboxRelayWorker {

    public enum Result { NONE, PUBLISHED, FAILED }

    private final CouponIssuanceOutboxRepository outboxRepository;
    private final ObjectMapper objectMapper;
    private final CustomKafkaProducer producer;

    static final TypeReference<DomainEventEnvelope<CouponIssuedPayload>> ENVELOPE_TYPE = new TypeReference<>() {};

    static final int MAX_RETRY = 10;
    static final Duration BASE_BACKOFF = Duration.ofSeconds(30); // 30초, 1분, 2분, 4분 ... (총 약 4시간 시도 후 dead)

    @Transactional
    public Result relayOne() {
        var now = LocalDateTime.now();
        var createdBefore = now.minusMinutes(1);

        var entityOpt = outboxRepository.claimOneUnpublishedForRetry(createdBefore, now);
        if (entityOpt.isEmpty()) {
            return Result.NONE;
        }

        CouponIssuanceOutboxEvent entity = entityOpt.get();

        try {
            // payload 컬럼에는 envelope 전체가 JSON 으로 저장돼 있다 (CouponExternalEventRecorder).
            // CouponIssuedPayload 로 바로 읽으면 필드가 모두 null 이 되므로 envelope 로 읽고 payload 를 꺼낸다.
            DomainEventEnvelope<CouponIssuedPayload> stored =
                    objectMapper.readValue(entity.getPayload(), ENVELOPE_TYPE);
            if (stored == null || stored.payload() == null) {
                throw new IllegalStateException("outbox payload 에 envelope.payload 가 없음");
            }

            DomainEventEnvelope<CouponIssuedPayload> envelope =
                    DomainEventEnvelope.of(
                            entity.getEventId(),
                            entity.getEventType(),
                            entity.getSource(),
                            stored.payload()
                    );

            producer.sendIssuedMessage(envelope);
            entity.markPublished(); // 커밋 시 dirty checking 으로 UPDATE
            return Result.PUBLISHED;
        } catch (Exception e) {
            // 실패 → published=false 유지 + 백오프/dead 기록.
            // 예외는 여기서 잡았으므로 트랜잭션은 정상 커밋되고, 실패 기록이 DB 에 남는다.
            entity.recordPublishFailure(now, MAX_RETRY, BASE_BACKOFF);
            if (entity.isDead()) {
                log.error("[failed-relay] 최대 재전송 횟수({}) 초과 → dead. outboxId={}, eventId={}",
                        MAX_RETRY, entity.getId(), entity.getEventId(), e);
            } else {
                log.warn("[failed-relay] publish failed {}회. 다음 시도={}, outboxId={}, eventId={}",
                        entity.getRetryCount(), entity.getNextRetryAt(), entity.getId(), entity.getEventId(), e);
            }
            return Result.FAILED;
        }
    }
}

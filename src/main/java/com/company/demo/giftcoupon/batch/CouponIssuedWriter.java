package com.company.demo.giftcoupon.batch;

import com.company.demo.common.response.error.ErrorCode;
import com.company.demo.giftcoupon.batch.exception.DataIntegritySkipException;
import com.company.demo.giftcoupon.batch.exception.RetryInfraException;
import com.company.demo.giftcoupon.outbox.domain.event.CouponIssuedBatchEvent;
import com.company.demo.giftcoupon.outbox.domain.event.CouponIssuedPayload;
import com.company.demo.giftcoupon.outbox.domain.event.DomainEventEnvelope;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.batch.item.Chunk;
import org.springframework.batch.item.ItemWriter;
import org.springframework.context.ApplicationEventPublisher;
import org.springframework.dao.DataAccessException;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.stereotype.Component;

import java.util.ArrayList;
import java.util.List;

@Slf4j
@Component
@RequiredArgsConstructor
public class CouponIssuedWriter implements ItemWriter<ProcessedCouponData> {

    private final CouponIssuePersister couponIssuePersister;
    private final ApplicationEventPublisher applicationEventPublisher;

    @Override
    public void write(Chunk<? extends ProcessedCouponData> items) {
        log.info("writer 호출! chunkSize={}", items.size());

        List<DomainEventEnvelope<CouponIssuedPayload>> envelopes = new ArrayList<>();

        for (ProcessedCouponData data : items) {
            try {
                DomainEventEnvelope<CouponIssuedPayload> envelope = couponIssuePersister.persist(data);
                log.debug("coupon/outbox 저장 완료: couponId={}, eventId={}",
                        data.coupon().getId(), envelope.eventId());
                envelopes.add(envelope);
            }
            // 유니크 제약(uk_coupon_user_promotion) 위반 = 이미 발급된 쿠폰. 재시도해도 소용없으므로 skip 대상.
            // DataIntegrityViolationException 은 DataAccessException 의 하위 타입이라 먼저 잡아야 한다.
            catch (DataIntegrityViolationException e) {
                log.warn("데이터 무결성 위반(중복 발급 등) userId={}, promotionId={}",
                        data.coupon().getUserId(), data.coupon().getPromotionId());
                throw new DataIntegritySkipException(ErrorCode.DATA_INTEGRITY_VIOLATION);
            }
            // 그 외 DB 접근 오류(커넥션, 락 타임아웃 등)는 일시 장애로 보고, skip 후 Redis 지연 큐에서 백오프 재시도한다.
            catch (DataAccessException e) {
                log.error("DB access error", e);
                throw new RetryInfraException(ErrorCode.DB_CONNECTION_FAILED);
            }
        }
        applicationEventPublisher.publishEvent(new CouponIssuedBatchEvent(envelopes));
        log.info("publishEvent 호출됨, {}건", envelopes.size());
    }
}

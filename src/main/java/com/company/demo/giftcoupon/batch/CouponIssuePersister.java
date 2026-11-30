package com.company.demo.giftcoupon.batch;

import com.company.demo.common.constant.Source;
import com.company.demo.giftcoupon.domain.repository.CouponRepository;
import com.company.demo.giftcoupon.outbox.domain.event.CouponIssuedPayload;
import com.company.demo.giftcoupon.outbox.domain.event.DomainEventEnvelope;
import com.company.demo.giftcoupon.outbox.recorder.CouponExternalEventRecorder;
import lombok.RequiredArgsConstructor;
import org.springframework.stereotype.Component;

/**
 * 쿠폰 1건 발급의 "DB 반영" 단위: Coupon 저장 → Envelope 생성 → Outbox 기록.
 * 배치 writer 와 실패 재처리기가 같은 로직을 쓰도록 분리했다.
 * 트랜잭션은 호출자(chunk 트랜잭션 / 재처리 트랜잭션)의 것을 그대로 따른다.
 */
@Component
@RequiredArgsConstructor
public class CouponIssuePersister {

    private final CouponRepository couponRepository;
    private final CouponExternalEventRecorder eventRecorder;

    public DomainEventEnvelope<CouponIssuedPayload> persist(ProcessedCouponData data) {
        couponRepository.save(data.coupon());

        DomainEventEnvelope<CouponIssuedPayload> envelope =
                data.event().toEnvelope(
                        Source.COUPON_ISSUANCE_SERVICE,
                        data.coupon().getId(),
                        data.coupon().getPromotionId(),
                        data.coupon().getUserId()
                );

        eventRecorder.record(envelope);
        return envelope;
    }
}

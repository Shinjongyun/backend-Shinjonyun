package com.company.demo.giftcoupon.outbox.domain.event;

import java.util.List;

/**
 * chunk 1개에서 발급된 쿠폰 이벤트 묶음.
 *
 * List 를 그대로 publishEvent() 하면 런타임에는 제네릭 정보가 없는 List 라서
 * List<DomainEventEnvelope<CouponIssuedPayload>> 를 받는 리스너와 타입이 맞지 않아 호출되지 않는다.
 * 구체 타입으로 감싸서 리스너가 확실히 매칭되게 한다.
 */
public record CouponIssuedBatchEvent(List<DomainEventEnvelope<CouponIssuedPayload>> envelopes) {
    public CouponIssuedBatchEvent {
        envelopes = List.copyOf(envelopes);
    }
}

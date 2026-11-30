package com.company.demo.giftcoupon.batch;

import com.company.demo.common.constant.Source;
import com.company.demo.common.response.error.ErrorCode;
import com.company.demo.giftcoupon.batch.exception.RetryInfraException;
import com.company.demo.giftcoupon.domain.repository.CouponRepository;
import com.company.demo.giftcoupon.outbox.domain.event.CouponIssuedPayload;
import com.company.demo.giftcoupon.outbox.domain.event.DomainEventEnvelope;
import com.company.demo.giftcoupon.outbox.recorder.CouponExternalEventRecorder;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.batch.item.Chunk;
import org.springframework.batch.item.ItemWriter;
import org.springframework.context.ApplicationEventPublisher;
import org.springframework.dao.DataAccessException;
import org.springframework.stereotype.Component;

import java.util.ArrayList;
import java.util.List;

@Slf4j
@Component
@RequiredArgsConstructor
public class CouponIssuedWriter implements ItemWriter<ProcessedCouponData> {

    private final CouponRepository couponRepository;
    private final ApplicationEventPublisher applicationEventPublisher;
    private final CouponExternalEventRecorder eventRecorder;

    @Override
    public void write(Chunk<? extends ProcessedCouponData> items) {
        log.info("writer 호출! chunkSize={}", items.size());

        List<DomainEventEnvelope<CouponIssuedPayload>> envelopes = new ArrayList<>();

        for (ProcessedCouponData data : items) {
            try {
                log.info("[1] before save, userId={}", data.coupon().getUserId());
                couponRepository.save(data.coupon());
                log.info("[2] after save, couponId={}", data.coupon().getId());

                DomainEventEnvelope<CouponIssuedPayload> envelope =
                        data.event().toEnvelope(
                                Source.COUPON_ISSUANCE_SERVICE,
                                data.coupon().getId(),
                                data.coupon().getPromotionId(),
                                data.coupon().getUserId()
                        );
                log.info("[3] after envelope build: eventId={}", envelope.eventId());

                eventRecorder.record(envelope);
                log.info("[4] after outbox record");

                envelopes.add(envelope);
            }
            // 데이터성 오류(제약 위반 등)는 processor 단계에서 걸러진다고 가정.
            // writer 는 DB 접근 오류를 retry 대상으로만 분류한다.
            catch (DataAccessException e) {
                log.error("DB access error", e);
                throw new RetryInfraException(ErrorCode.DB_CONNECTION_FAILED);
            }
        }
        applicationEventPublisher.publishEvent(List.copyOf(envelopes));
        log.info("[5] publishEvent 호출됨, {}건", envelopes.size());
    }
}

package com.company.demo.giftcoupon.outbox.listener;

import com.company.demo.common.client.CustomKafkaProducer;
import com.company.demo.giftcoupon.outbox.domain.event.CouponIssuedBatchEvent;
import com.company.demo.giftcoupon.outbox.domain.event.CouponIssuedPayload;
import com.company.demo.giftcoupon.outbox.domain.event.DomainEventEnvelope;
import com.company.demo.giftcoupon.outbox.domain.repository.CouponIssuanceOutboxRepository;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.scheduling.annotation.Async;
import org.springframework.stereotype.Component;
import org.springframework.transaction.annotation.Transactional;
import org.springframework.transaction.event.TransactionPhase;
import org.springframework.transaction.event.TransactionalEventListener;

import java.util.ArrayList;
import java.util.List;

@Slf4j
@Component
@RequiredArgsConstructor
public class CouponIssuedEventMessageListener {
    private final CustomKafkaProducer customKafkaProducer;
    private final CouponIssuanceOutboxRepository couponIssuanceOutboxRepository;

    @Async
    @Transactional(propagation = org.springframework.transaction.annotation.Propagation.REQUIRES_NEW)
    @TransactionalEventListener(phase = TransactionPhase.AFTER_COMMIT)
    public void sendMessageHandler(CouponIssuedBatchEvent event) {
        List<DomainEventEnvelope<CouponIssuedPayload>> envelopes = event.envelopes();
        List<String> publishedEventIds = new ArrayList<>();

        for (DomainEventEnvelope<CouponIssuedPayload> envelope : envelopes) {
            try {
                customKafkaProducer.sendIssuedMessage(envelope);
                publishedEventIds.add(envelope.eventId());
            } catch (Exception e) {
                // Kafka 실패 건은 relay가 회수
                log.error("kafka send failed. eventId={}", envelope.eventId(), e);
            }
        }

        if (!publishedEventIds.isEmpty()) {
            couponIssuanceOutboxRepository.markPublishedByEventIds(publishedEventIds);
        }

        log.info("카프카 메세지 전송 완료! kafka {}건, markPublished {}건",
                publishedEventIds.size(), publishedEventIds.size());
    }
}

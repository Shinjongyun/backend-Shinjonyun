package com.company.demo.common.client;

import com.company.demo.common.constant.KafkaTopic;
import com.company.demo.giftcoupon.outbox.domain.event.CouponIssuedPayload;
import com.company.demo.giftcoupon.outbox.domain.event.DomainEventEnvelope;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;
import org.springframework.stereotype.Component;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;

@Slf4j
@RequiredArgsConstructor
@Component
public class CustomKafkaProducer {
    private final KafkaTemplate<String, DomainEventEnvelope<CouponIssuedPayload>> issuedKafkaTemplate;

    public void sendIssuedMessage(DomainEventEnvelope<CouponIssuedPayload> envelope) throws ExecutionException, InterruptedException {
        issuedKafkaTemplate.send(KafkaTopic.COUPON_ISSUED, envelope)
                .get();
    }

    /**
     * 여러 건을 한 번에 보낸다: 전부 send() 로 넘긴 뒤 응답(ack)을 마지막에 모아서 확인한다.
     * 한 건씩 send().get() 하면 매번 broker 왕복을 기다리지만, 이렇게 하면 producer 가 배치로 묶어 보낸다.
     *
     * @return ack 를 받은(전송 성공한) eventId 목록. 실패한 건은 빠진다 (outbox relay 가 회수).
     */
    public List<String> sendIssuedMessages(List<DomainEventEnvelope<CouponIssuedPayload>> envelopes) {
        List<CompletableFuture<SendResult<String, DomainEventEnvelope<CouponIssuedPayload>>>> futures =
                new ArrayList<>(envelopes.size());
        for (DomainEventEnvelope<CouponIssuedPayload> envelope : envelopes) {
            CompletableFuture<SendResult<String, DomainEventEnvelope<CouponIssuedPayload>>> future;
            try {
                future = issuedKafkaTemplate.send(KafkaTopic.COUPON_ISSUED, envelope);
            } catch (Exception e) {   // 직렬화 실패 · 메타데이터 대기 초과 등 send() 자체가 던지는 경우
                future = CompletableFuture.failedFuture(e);
            }
            futures.add(future);
        }

        List<String> succeeded = new ArrayList<>(envelopes.size());
        for (int i = 0; i < envelopes.size(); i++) {
            String eventId = envelopes.get(i).eventId();
            try {
                futures.get(i).get();
                succeeded.add(eventId);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                log.error("kafka send interrupted. eventId={}", eventId, e);
            } catch (Exception e) {
                log.error("kafka send failed. eventId={}", eventId, e);
            }
        }
        return succeeded;
    }
}

package com.company.demo.giftcoupon.outbox.relay;

import com.company.demo.common.client.CustomKafkaProducer;
import com.company.demo.giftcoupon.outbox.domain.entity.CouponIssuanceOutboxEvent;
import com.company.demo.giftcoupon.outbox.domain.event.CouponIssuedPayload;
import com.company.demo.giftcoupon.outbox.domain.event.DomainEventEnvelope;
import com.company.demo.giftcoupon.outbox.domain.repository.CouponIssuanceOutboxRepository;
import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.*;
import org.mockito.junit.jupiter.MockitoExtension;

import java.time.LocalDateTime;
import java.util.Optional;

import static org.mockito.ArgumentMatchers.*;
import static org.mockito.Mockito.*;

@ExtendWith(MockitoExtension.class)
class IssuedFailedOutboxRelayTest {

    @Mock
    private CouponIssuanceOutboxRepository outboxRepository;

    @Mock
    private ObjectMapper objectMapper;

    @Mock
    private CustomKafkaProducer producer;

    private IssuedFailedOutboxRelay relay;

    /** outbox payload 컬럼에 저장된 envelope 를 읽은 결과 */
    private static DomainEventEnvelope<CouponIssuedPayload> stored(CouponIssuedPayload payload) {
        return DomainEventEnvelope.of("stored-evt", "COUPON_ISSUED", "giftcoupon", payload);
    }

    @BeforeEach
    void setUp() {
        relay = new IssuedFailedOutboxRelay(new IssuedFailedOutboxRelayWorker(outboxRepository, objectMapper, producer));
    }

    @Test
    @DisplayName("아웃박스 테이블이 비어있을 시 아무것도 하지 않음")
    void relay_whenNoUnpublished_thenDoNothing() {
        // given
        when(outboxRepository.claimOneUnpublishedForRetry(any(LocalDateTime.class), any(LocalDateTime.class)))
                .thenReturn(Optional.empty());

        // when
        relay.relayMany();   // 내부에서 첫 호출에 empty 반환 → 바로 종료

        // then
        verify(outboxRepository, times(1))
                .claimOneUnpublishedForRetry(any(LocalDateTime.class), any(LocalDateTime.class));
        verifyNoInteractions(objectMapper, producer);
    }

    @Test
    @DisplayName("아웃박스를 클레임해서 퍼블리시하기")
    void relay_whenSuccess_thenPublishAndMarkPublished() throws Exception {
        // given
        CouponIssuanceOutboxEvent entity = mock(CouponIssuanceOutboxEvent.class);

        // 첫 번째 호출에서는 엔티티 하나 반환, 두 번째 호출부터는 더 이상 없다고 가정
        when(outboxRepository.claimOneUnpublishedForRetry(any(LocalDateTime.class), any(LocalDateTime.class)))
                .thenReturn(Optional.of(entity), Optional.empty());

        when(entity.getEventId()).thenReturn("evt-123");
        when(entity.getEventType()).thenReturn("COUPON_ISSUANCE_SERVICE");
        when(entity.getSource()).thenReturn("giftcoupon");
        when(entity.getPayload()).thenReturn("{\"userId\":1,\"couponId\":10,\"issuedAt\":\"2025-11-12T09:00:00\"}");

        CouponIssuedPayload payload = CouponIssuedPayload.of(
                1L,
                10L,
                LocalDateTime.parse("2025-11-12T09:00:00"),
                3L
        );
        when(objectMapper.readValue(anyString(), any(TypeReference.class)))
                .thenReturn(stored(payload));

        ArgumentCaptor<DomainEventEnvelope<CouponIssuedPayload>> captor =
                ArgumentCaptor.forClass((Class) DomainEventEnvelope.class);

        // when
        relay.relayMany(); // 내부에서 최대 N번 루프, 여기서는 1건 처리 후 empty 받아서 종료

        // then: 카프카 전송 1회
        verify(producer, times(1)).sendIssuedMessage(captor.capture());

        DomainEventEnvelope<CouponIssuedPayload> sent = captor.getValue();
        Assertions.assertEquals("evt-123", sent.eventId());
        Assertions.assertEquals("COUPON_ISSUANCE_SERVICE", sent.eventType());
        Assertions.assertEquals("giftcoupon", sent.source());
        Assertions.assertEquals(10L, sent.payload().couponId());
        Assertions.assertEquals(3L, sent.payload().promotionId());

        // then: 성공 마킹 1회
        verify(entity, times(1)).markPublished();
    }

    @Test
    @DisplayName("아웃박스의 페이로드 파싱 중 에러 → is_published는 false 유지")
    void relay_whenJsonParseFails_thenDoNotPublishNorMark_andPublishedRemainsFalse() throws Exception {
        // given: 실제 엔티티 생성(스파이)
        CouponIssuanceOutboxEvent entity = spy(
                CouponIssuanceOutboxEvent.builder()
                        .id(1L)
                        .eventId("evt-parse-fail")
                        .eventType("COUPON_ISSUANCE_SERVICE")
                        .source("giftcoupon")
                        .payload("malformed-json")
                        .createdAt(LocalDateTime.now().minusMinutes(1))
                        .published(false)
                        .build()
        );

        when(outboxRepository.claimOneUnpublishedForRetry(any(LocalDateTime.class), any(LocalDateTime.class)))
                .thenReturn(Optional.of(entity), Optional.empty());

        // JSON 파싱 실패 유도
        when(objectMapper.readValue(anyString(), any(TypeReference.class)))
                .thenThrow(new RuntimeException("parse error"));

        // when
        relay.relayMany();

        // then: 카프카 전송 시도조차 안 함
        verifyNoInteractions(producer);
        // then: markPublished 호출 안 됨
        verify(entity, never()).markPublished();
        Assertions.assertFalse(entity.isPublished(), "published 플래그가 false여야 한다");
    }

    @Test
    @DisplayName("퍼블리시 중 에러 → is_published는 false 유지")
    void relay_whenKafkaSendThrows_thenDoNotMarkPublished_andPublishedRemainsFalse() throws Exception {
        // given: 실제 엔티티 생성(스파이)
        CouponIssuanceOutboxEvent entity = spy(
                CouponIssuanceOutboxEvent.builder()
                        .id(2L)
                        .eventId("evt-broker-down")
                        .eventType("COUPON_ISSUANCE_SERVICE")
                        .source("giftcoupon")
                        .payload("{\"userId\":2,\"couponId\":20,\"issuedAt\":\"2025-11-12T09:05:00\"}")
                        .createdAt(LocalDateTime.now().minusMinutes(1))
                        .published(false)
                        .build()
        );

        when(outboxRepository.claimOneUnpublishedForRetry(any(LocalDateTime.class), any(LocalDateTime.class)))
                .thenReturn(Optional.of(entity), Optional.empty());

        CouponIssuedPayload payload = CouponIssuedPayload.of(
                2L, 20L, LocalDateTime.parse("2025-11-12T09:05:00"), 3L);
        when(objectMapper.readValue(anyString(), any(TypeReference.class)))
                .thenReturn(stored(payload));

        // 카프카 전송 예외 유도
        doThrow(new RuntimeException("broker down"))
                .when(producer).sendIssuedMessage(any(DomainEventEnvelope.class));

        // when
        relay.relayMany();

        // then: sendIssuedMessage는 한 번 호출 시도
        verify(producer, times(1)).sendIssuedMessage(any());
        // then: 성공 마킹은 호출되지 않음
        verify(entity, never()).markPublished();
        Assertions.assertFalse(entity.isPublished(), "published 플래그가 false여야 한다");
    }

    @Test
    @DisplayName("이전 실행에서 실패한 아웃박스 이벤트가 다음 실행에서 재시도되어 성공적으로 퍼블리시됨")
    void relay_whenFirstAttemptFails_thenRetryAndPublishSuccessfully() throws Exception {
        // given: 실제 엔티티 생성(스파이)
        CouponIssuanceOutboxEvent entity = spy(
                CouponIssuanceOutboxEvent.builder()
                        .id(3L)
                        .eventId("evt-retry-success")
                        .eventType("COUPON_ISSUANCE_SERVICE")
                        .source("giftcoupon")
                        .payload("{\"userId\":3,\"couponId\":30,\"issuedAt\":\"2025-11-12T09:10:00\"}")
                        .createdAt(LocalDateTime.now().minusMinutes(1))
                        .published(false)
                        .build()
        );

        // claimOneUnpublishedForRetry 호출 순서:
        // 1번째 relay(): 1) entity 반환 → 실패 → 같은 건 무한 재시도 방지를 위해 이번 주기 중단
        // 2번째 relay(): 2) entity 반환 → 성공, 3) empty
        when(outboxRepository.claimOneUnpublishedForRetry(any(LocalDateTime.class), any(LocalDateTime.class)))
                .thenReturn(
                        Optional.of(entity),
                        Optional.of(entity),
                        Optional.empty()
                );

        CouponIssuedPayload payload = CouponIssuedPayload.of(
                3L,
                30L,
                LocalDateTime.parse("2025-11-12T09:10:00"),
                5L
        );

        // JSON 파싱: 1차 호출(1번째 relay) → 예외, 2차 호출(2번째 relay) → 정상
        when(objectMapper.readValue(anyString(), any(TypeReference.class)))
                .thenThrow(new RuntimeException("temporary parse error")) // 1차 배치 실행 시
                .thenReturn(stored(payload));                                    // 2차 배치 실행 시

        // when 1차 실행: 파싱 에러 발생 → publish / markPublished 둘 다 안 됨
        relay.relayMany();

        // then (1차 실행 결과 확인)
        verify(producer, times(0)).sendIssuedMessage(any());
        verify(entity, never()).markPublished();
        Assertions.assertFalse(entity.isPublished(), "1차 시도 후에도 published는 false 여야 한다");

        // when 2차 실행: 재시도 시에는 파싱 성공 + 카프카 전송 성공
        relay.relayMany();

        // then (2차 실행 결과 확인)
        verify(producer, times(1)).sendIssuedMessage(any(DomainEventEnvelope.class));
        verify(entity, times(1)).markPublished();
        Assertions.assertTrue(entity.isPublished(), "2차 시도 후에는 published가 true 여야 한다");
    }

    private CouponIssuanceOutboxEvent unpublished(long id) {
        return CouponIssuanceOutboxEvent.builder()
                .id(id)
                .eventId("evt-" + id)
                .eventType("COUPON_ISSUANCE_SERVICE")
                .source("giftcoupon")
                .payload("{}")
                .createdAt(LocalDateTime.now().minusMinutes(5))
                .published(false)
                .build();
    }

    @Test
    @DisplayName("전송 실패 시 retry_count 증가 + next_retry_at 을 뒤로 미룸 (다음 주기에 맨 앞을 막지 않음)")
    void relay_whenFails_thenIncreaseRetryCountAndBackoff() throws Exception {
        CouponIssuanceOutboxEvent entity = unpublished(10L);
        when(outboxRepository.claimOneUnpublishedForRetry(any(LocalDateTime.class), any(LocalDateTime.class)))
                .thenReturn(Optional.of(entity));
        when(objectMapper.readValue(anyString(), any(TypeReference.class)))
                .thenThrow(new RuntimeException("poison"));

        LocalDateTime before = LocalDateTime.now();
        relay.relayMany();

        Assertions.assertEquals(1, entity.getRetryCount());
        Assertions.assertFalse(entity.isDead());
        Assertions.assertNotNull(entity.getNextRetryAt());
        Assertions.assertTrue(entity.getNextRetryAt().isAfter(before), "next_retry_at 이 미래로 밀려야 한다");
        Assertions.assertFalse(entity.isPublished());
    }

    @Test
    @DisplayName("최대 재전송 횟수만큼 실패하면 dead 로 빠지고 더 이상 대상이 아님")
    void relay_whenFailsMaxTimes_thenDead() throws Exception {
        CouponIssuanceOutboxEvent entity = unpublished(11L);
        when(outboxRepository.claimOneUnpublishedForRetry(any(LocalDateTime.class), any(LocalDateTime.class)))
                .thenReturn(Optional.of(entity));
        when(objectMapper.readValue(anyString(), any(TypeReference.class)))
                .thenThrow(new RuntimeException("poison"));

        for (int i = 0; i < IssuedFailedOutboxRelayWorker.MAX_RETRY; i++) {
            relay.relayMany(); // 주기마다 1건 실패 후 중단
        }

        Assertions.assertEquals(IssuedFailedOutboxRelayWorker.MAX_RETRY, entity.getRetryCount());
        Assertions.assertTrue(entity.isDead(), "최대 횟수 도달 시 dead 여야 한다");
        Assertions.assertFalse(entity.isPublished());
        verifyNoInteractions(producer);
    }

    @Test
    @DisplayName("outbox 에 저장된 envelope JSON 을 실제로 파싱해서 payload 가 채워진 채 전송한다")
    void relay_parsesStoredEnvelopeJson() throws Exception {
        ObjectMapper realMapper = new ObjectMapper().findAndRegisterModules();
        CouponIssuedPayload payload = CouponIssuedPayload.of(7L, 70L, LocalDateTime.parse("2025-11-12T09:00:00"), 5L);
        // CouponExternalEventRecorder 와 같은 방식: envelope 전체를 JSON 으로 저장
        String storedJson = realMapper.writeValueAsString(
                DomainEventEnvelope.of("evt-real", "COUPON_ISSUED", "giftcoupon", payload));

        CouponIssuanceOutboxEvent entity = mock(CouponIssuanceOutboxEvent.class);
        when(outboxRepository.claimOneUnpublishedForRetry(any(LocalDateTime.class), any(LocalDateTime.class)))
                .thenReturn(Optional.of(entity), Optional.empty());
        when(entity.getEventId()).thenReturn("evt-real");
        when(entity.getEventType()).thenReturn("COUPON_ISSUED");
        when(entity.getSource()).thenReturn("giftcoupon");
        when(entity.getPayload()).thenReturn(storedJson);

        new IssuedFailedOutboxRelay(new IssuedFailedOutboxRelayWorker(outboxRepository, realMapper, producer)).relayMany();

        @SuppressWarnings({"unchecked", "rawtypes"})
        ArgumentCaptor<DomainEventEnvelope<CouponIssuedPayload>> captor =
                ArgumentCaptor.forClass((Class) DomainEventEnvelope.class);
        verify(producer).sendIssuedMessage(captor.capture());
        Assertions.assertEquals(payload, captor.getValue().payload());
        verify(entity).markPublished();
    }
}
package com.company.demo.giftcoupon.batch;

import com.company.demo.common.constant.EventType;
import com.company.demo.common.response.error.ErrorCode;
import com.company.demo.giftcoupon.batch.exception.RetryInfraException;
import com.company.demo.giftcoupon.domain.entity.Coupon;
import com.company.demo.giftcoupon.domain.repository.CouponRepository;
import com.company.demo.giftcoupon.outbox.domain.event.CouponIssuedEvent;
import com.company.demo.giftcoupon.outbox.domain.event.CouponIssuedPayload;
import com.company.demo.giftcoupon.outbox.domain.event.DomainEventEnvelope;
import com.company.demo.giftcoupon.outbox.recorder.CouponExternalEventRecorder;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.ArgumentCaptor;
import org.mockito.InjectMocks;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.batch.item.Chunk;
import org.springframework.context.ApplicationEventPublisher;
import org.springframework.dao.DataAccessResourceFailureException;

import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/**
 * CouponIssuedWriter 가:
 *   1) item 마다 couponRepository.save() + eventRecorder.record() 를 호출하고,
 *   2) chunk 전체를 "List<Envelope>" 하나로 묶어서 publishEvent() 로 한 번만 발행하며,
 *   3) List 안의 각 envelope payload 에 couponId/userId/promotionId 가 정확히 담기는지
 * 를 검증한다.
 *
 * SkipException 처리는 writer 책임에서 빠졌으므로 다루지 않는다 (→ processor 담당).
 */
@ExtendWith(MockitoExtension.class)
@DisplayName("CouponIssuedWriter 단위 테스트 — 배치 발행 검증")
class CouponIssuedWriterTest {

    @Mock private CouponRepository couponRepository;
    @Mock private ApplicationEventPublisher applicationEventPublisher;
    @Mock private CouponExternalEventRecorder eventRecorder;

    private CouponIssuedWriter writer;

    @org.junit.jupiter.api.BeforeEach
    void setUpWriter() {
        // persister 는 실제 객체로 두고 그 안의 repository/recorder 만 mock → 기존 검증(save/record 호출)이 그대로 유효
        writer = new CouponIssuedWriter(new CouponIssuePersister(couponRepository, eventRecorder), applicationEventPublisher);
    }

    /**
     * Coupon 엔티티는 @GeneratedValue(IDENTITY) 지만 단위테스트에선 save() 가 mock 이라
     * id 가 채워지지 않는다. writer 는 save() 후 coupon.getId() 를 envelope 에 쓰므로,
     * 테스트용 데이터는 id 를 미리 세팅해 "save 이후 id 가 할당된 상태" 를 모사한다.
     */
    private ProcessedCouponData item(Long couponId, Long userId, Long promotionId) {
        Coupon coupon = Coupon.builder()
                .id(couponId)
                .userId(userId)
                .promotionId(promotionId)
                .code("CODE-" + couponId)
                .eventType(EventType.ISSUED_EVENT)
                .build();
        CouponIssuedEvent event = CouponIssuedEvent.of(EventType.ISSUED_EVENT);
        return ProcessedCouponData.builder().coupon(coupon).event(event).build();
    }

    @Test
    @DisplayName("chunk 1건: save/record 각 1회, publishEvent 는 1건짜리 List 로 1회")
    void write_singleItem_publishesSingletonList() {
        ProcessedCouponData data = item(10L, 1L, 100L);

        writer.write(new Chunk<>(data));

        verify(couponRepository, times(1)).save(data.coupon());
        verify(eventRecorder, times(1)).record(any());

        @SuppressWarnings({"unchecked", "rawtypes"})
        ArgumentCaptor<List<DomainEventEnvelope<CouponIssuedPayload>>> captor =
                (ArgumentCaptor) ArgumentCaptor.forClass(List.class);
        verify(applicationEventPublisher, times(1)).publishEvent(captor.capture());

        List<DomainEventEnvelope<CouponIssuedPayload>> batch = captor.getValue();
        assertThat(batch).hasSize(1);
        assertThat(batch.get(0).payload().couponId()).isEqualTo(10L);
        assertThat(batch.get(0).payload().userId()).isEqualTo(1L);
        assertThat(batch.get(0).payload().promotionId()).isEqualTo(100L);
    }

    @Test
    @DisplayName("chunk 10건: save/record 는 10회, publishEvent 는 List(size=10) 로 단 1회")
    void write_tenItems_batchesAllIntoOnePublishEvent() {
        List<ProcessedCouponData> items = List.of(
                item(11L, 1L, 100L),
                item(12L, 2L, 100L),
                item(13L, 3L, 100L),
                item(14L, 4L, 100L),
                item(15L, 5L, 100L),
                item(16L, 6L, 200L),
                item(17L, 7L, 200L),
                item(18L, 8L, 200L),
                item(19L, 9L, 200L),
                item(20L, 10L, 200L)
        );

        writer.write(new Chunk<>(items));

        // 건당 save + record
        verify(couponRepository, times(10)).save(any(Coupon.class));
        verify(eventRecorder, times(10)).record(any());

        // ─── 핵심: List 로 1회만 발행 ───
        @SuppressWarnings({"unchecked", "rawtypes"})
        ArgumentCaptor<List<DomainEventEnvelope<CouponIssuedPayload>>> publishCaptor =
                (ArgumentCaptor) ArgumentCaptor.forClass(List.class);
        verify(applicationEventPublisher, times(1)).publishEvent(publishCaptor.capture());

        List<DomainEventEnvelope<CouponIssuedPayload>> batch = publishCaptor.getValue();

        // List 에 정확히 10개, 입력 순서 그대로
        assertThat(batch).hasSize(10);
        assertThat(batch).extracting(e -> e.payload().couponId())
                .containsExactly(11L, 12L, 13L, 14L, 15L, 16L, 17L, 18L, 19L, 20L);
        assertThat(batch).extracting(e -> e.payload().userId())
                .containsExactly(1L, 2L, 3L, 4L, 5L, 6L, 7L, 8L, 9L, 10L);
        assertThat(batch).extracting(e -> e.payload().promotionId())
                .containsExactly(100L, 100L, 100L, 100L, 100L, 200L, 200L, 200L, 200L, 200L);

        // ─── 추가: outbox 에 기록된 envelope == publish 된 envelope (같은 eventId 집합) ───
        // relay/listener 의 "같은 eventId 로 markPublished" 가 성립하려면
        // record() 로 저장한 것과 publishEvent() 로 나간 것이 동일 eventId 여야 한다.
        @SuppressWarnings({"unchecked", "rawtypes"})
        ArgumentCaptor<DomainEventEnvelope<CouponIssuedPayload>> recordCaptor =
                (ArgumentCaptor) ArgumentCaptor.forClass(DomainEventEnvelope.class);
        verify(eventRecorder, times(10)).record(recordCaptor.capture());

        List<String> recordedEventIds = recordCaptor.getAllValues().stream()
                .map(DomainEventEnvelope::eventId).toList();
        List<String> publishedEventIds = batch.stream()
                .map(DomainEventEnvelope::eventId).toList();

        assertThat(publishedEventIds)
                .as("publish 된 eventId 들이 outbox 에 기록된 eventId 들과 정확히 일치")
                .containsExactlyElementsOf(recordedEventIds);
    }

    @Test
    @DisplayName("DB 접근 오류(transient) → RetryInfraException, publishEvent 는 호출되지 않는다")
    void write_whenDbAccessFails_throwsRetryInfraException_andDoesNotPublish() {
        ProcessedCouponData data = item(1L, 1L, 100L);
        when(couponRepository.save(any())).thenThrow(
                new DataAccessResourceFailureException("connection lost"));

        assertThatThrownBy(() -> writer.write(new Chunk<>(data)))
                .isInstanceOf(RetryInfraException.class)
                .satisfies(ex -> assertThat(((RetryInfraException) ex).getErrorCode())
                        .isEqualTo(ErrorCode.DB_CONNECTION_FAILED));

        // 예외로 종료됐으므로 outbox 기록도, 이벤트 발행도 되지 않아야 한다.
        verify(eventRecorder, never()).record(any());
        verify(applicationEventPublisher, never()).publishEvent(any(List.class));
    }

    @Test
    @DisplayName("chunk 10건 중 3번째 save 에서 DB 접근 오류 → RetryInfraException 전파, 앞 2건만 record, publish 는 호출 안 됨")
    void write_whenDbAccessFailsOn3rdItem_throwsRetryInfraException() {
        // given: 1, 2 는 정상 / 3 에서 터짐 / 그 뒤는 호출되지 않음
        when(couponRepository.save(any(Coupon.class)))
                .thenReturn(null)   // item 1
                .thenReturn(null)   // item 2
                .thenThrow(new DataAccessResourceFailureException("connection lost on 3rd"));

        List<ProcessedCouponData> items = List.of(
                item(11L, 1L, 100L),
                item(12L, 2L, 100L),
                item(13L, 3L, 100L),   // ← 여기서 터짐
                item(14L, 4L, 100L),
                item(15L, 5L, 100L),
                item(16L, 6L, 100L),
                item(17L, 7L, 100L),
                item(18L, 8L, 100L),
                item(19L, 9L, 100L),
                item(20L, 10L, 100L)
        );

        assertThatThrownBy(() -> writer.write(new Chunk<>(items)))
                .isInstanceOf(RetryInfraException.class)
                .satisfies(ex -> assertThat(((RetryInfraException) ex).getErrorCode())
                        .isEqualTo(ErrorCode.DB_CONNECTION_FAILED));

        // 3번째에서 save 호출 후 예외 → 총 save 3회, record 는 앞 2건만
        verify(couponRepository, times(3)).save(any(Coupon.class));
        verify(eventRecorder, times(2)).record(any());

        // writer 가 예외로 종료했으므로 publishEvent 는 호출되지 않는다 → chunk TX rollback
        //   (rollback 되면 record() 로 insert 된 1, 2번 outbox row 도 같이 rollback 돼서 일관성 유지)
        //   이 상태가 Spring Batch 의 retry 로 chunk 전체가 재시도되는 전제와 맞물린다.
        verify(applicationEventPublisher, never()).publishEvent(any(List.class));
    }

    @Test
    @DisplayName("유니크 제약 위반(중복 발급) → retry 대상이 아닌 DataIntegritySkipException 으로 변환")
    void write_duplicateCoupon_throwsDataIntegritySkipException() {
        ProcessedCouponData data = item(10L, 1L, 100L);
        when(couponRepository.save(any(Coupon.class)))
                .thenThrow(new org.springframework.dao.DataIntegrityViolationException("Duplicate entry '1-100'"));

        assertThatThrownBy(() -> writer.write(new Chunk<>(data)))
                .isInstanceOf(com.company.demo.giftcoupon.batch.exception.DataIntegritySkipException.class)
                .isNotInstanceOf(RetryInfraException.class)
                .satisfies(ex -> assertThat(((com.company.demo.giftcoupon.batch.exception.DataIntegritySkipException) ex).getErrorCode())
                        .isEqualTo(ErrorCode.DATA_INTEGRITY_VIOLATION));

        verify(eventRecorder, never()).record(any());
        verify(applicationEventPublisher, never()).publishEvent(any(List.class));
    }
}

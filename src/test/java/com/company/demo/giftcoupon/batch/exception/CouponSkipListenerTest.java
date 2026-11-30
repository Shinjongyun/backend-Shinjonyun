package com.company.demo.giftcoupon.batch.exception;

import com.company.demo.common.constant.EventType;
import com.company.demo.common.response.error.ErrorCode;
import com.company.demo.giftcoupon.batch.ProcessedCouponData;
import com.company.demo.giftcoupon.batch.retry.CouponIssueRetryQueue;
import com.company.demo.giftcoupon.domain.entity.Coupon;
import com.company.demo.giftcoupon.outbox.domain.event.CouponIssuedEvent;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.InjectMocks;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.data.redis.RedisConnectionFailureException;

import static org.assertj.core.api.Assertions.assertThatCode;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.Mockito.*;

@ExtendWith(MockitoExtension.class)
@DisplayName("CouponSkipListener — write skip 시 Redis 지연 큐 등록")
class CouponSkipListenerTest {

    @Mock private CouponIssueRetryQueue retryQueue;
    @InjectMocks private CouponSkipListener listener;

    private ProcessedCouponData item(long userId, long promotionId) {
        Coupon coupon = Coupon.builder()
                .userId(userId)
                .promotionId(promotionId)
                .eventType(EventType.ISSUED_EVENT)
                .build();
        return ProcessedCouponData.builder()
                .coupon(coupon)
                .event(CouponIssuedEvent.of(EventType.ISSUED_EVENT))
                .build();
    }

    @Test
    @DisplayName("RetryInfraException(retry 소진) → 지연 큐에 userId, promotionId 로 등록")
    void retryInfra_schedulesRetry() {
        when(retryQueue.scheduleRetry(1L, 100L)).thenReturn(1L);

        listener.onSkipInWrite(item(1L, 100L), new RetryInfraException(ErrorCode.DB_CONNECTION_FAILED));

        verify(retryQueue).scheduleRetry(1L, 100L);
    }

    @Test
    @DisplayName("중복 발급(DataIntegritySkipException) → 다시 해도 실패하므로 등록하지 않음")
    void dataIntegrity_doesNotSchedule() {
        listener.onSkipInWrite(item(1L, 100L), new DataIntegritySkipException(ErrorCode.DATA_INTEGRITY_VIOLATION));

        verifyNoInteractions(retryQueue);
    }

    @Test
    @DisplayName("Redis 도 안 되면 예외를 삼키고 로그만 남김 (배치를 멈추지 않음)")
    void redisDown_doesNotPropagate() {
        when(retryQueue.scheduleRetry(anyLong(), anyLong()))
                .thenThrow(new RedisConnectionFailureException("redis down"));

        assertThatCode(() -> listener.onSkipInWrite(item(1L, 100L),
                new RetryInfraException(ErrorCode.DB_CONNECTION_FAILED)))
                .doesNotThrowAnyException();
    }
}

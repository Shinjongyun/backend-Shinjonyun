package com.company.demo.giftcoupon.outbox.domain.repository;

import com.company.demo.giftcoupon.outbox.domain.entity.CouponIssuanceOutboxEvent;
import org.springframework.transaction.annotation.Transactional;

import java.time.LocalDateTime;
import java.util.Optional;

public interface CustomCouponIssuanceOutboxRepository {
    /**
     * @param createdBefore 이 시각 이전에 생성된 행만 (방금 만들어져 AFTER_COMMIT 리스너가 보내는 중인 건 제외)
     * @param now           next_retry_at 이 이 시각 이하인 행만 (백오프 중인 건 제외)
     */
    @Transactional
    Optional<CouponIssuanceOutboxEvent> claimOneUnpublishedForRetry(LocalDateTime createdBefore, LocalDateTime now);
}

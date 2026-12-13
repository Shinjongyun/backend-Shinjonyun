package com.company.demo.giftcoupon.batch.retry;

import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

/**
 * 재시도 시각이 된 요청을 Redis 지연 큐 → 발급 큐로 옮긴다.
 * 옮겨진 요청은 CouponRequestJobScheduler 가 띄우는 배치가 평소처럼 다시 처리한다.
 * 끄려면 coupon.issue-retry.enabled=false
 */
@Slf4j
@Component
@RequiredArgsConstructor
@ConditionalOnProperty(name = {"coupon.issue-retry.enabled", "coupon.issuer.enabled"}, havingValue = "true", matchIfMissing = true)
public class CouponIssueRetryScheduler {

    private static final int MAX_PER_RUN = 500;

    private final CouponIssueRetryQueue retryQueue;

    @Scheduled(fixedDelayString = "${coupon.issue-retry.fixed-delay-ms:10000}",
               initialDelayString = "${coupon.issue-retry.initial-delay-ms:10000}")
    public void moveDueRequests() {
        try {
            long moved = retryQueue.moveDueToRequestQueue(MAX_PER_RUN);
            if (moved > 0) {
                log.info("[issue-retry] 재시도 대상 {}건을 발급 큐로 이동", moved);
            }
        } catch (Exception e) {
            // Redis 장애: 지연 큐의 데이터는 그대로 남아 있으므로 다음 주기에 다시 시도된다
            log.error("[issue-retry] 지연 큐 이동 실패", e);
        }
    }
}

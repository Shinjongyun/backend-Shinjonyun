package com.company.demo.giftcoupon.outbox.domain.entity;

import com.company.demo.giftcoupon.outbox.domain.event.DomainEventEnvelope;
import jakarta.persistence.*;
import lombok.*;

import java.time.LocalDateTime;

@Entity
@Table(name = "coupon_issuance_outbox_event",
        indexes = {
                @Index(name = "idx_outbox_published_created", columnList = "is_published, created_at")
        })
@Getter
@NoArgsConstructor(access = AccessLevel.PROTECTED)
@AllArgsConstructor
@Builder
public class CouponIssuanceOutboxEvent {

    @Id
    @GeneratedValue(strategy = GenerationType.IDENTITY)
    @Column(name = "outbox_id")
    private Long id;

    @Column(name = "event_id", length = 36, unique = true, nullable = false)
    private String eventId;

    @Column(name = "event_type", length = 100, nullable = false)
    private String eventType;

    @Lob
    @Column(name = "payload", nullable = false)
    private String payload; // JSON

    @Column(name = "source", length = 100, nullable = false)
    private String source;

    @Column(name = "created_at", nullable = false)
    private LocalDateTime createdAt;

    @Column(name = "is_published", nullable = false)
    private boolean published;

    /** relay 재전송 실패 횟수. 기존 행이 있는 테이블에 컬럼이 추가돼도 0 으로 채워지도록 DEFAULT 지정 */
    @Column(name = "retry_count", nullable = false, columnDefinition = "int not null default 0")
    private int retryCount;

    /** 이 시각 이후에만 relay 대상. null 이면 바로 대상 (첫 시도) */
    @Column(name = "next_retry_at")
    private LocalDateTime nextRetryAt;

    /** 최대 재전송 횟수 초과 → relay 대상에서 제외, 사람이 확인 */
    @Column(name = "is_dead", nullable = false, columnDefinition = "bit(1) not null default 0")
    private boolean dead;

    public void markPublished() { this.published = true; }

    /**
     * relay 재전송 실패 기록.
     * 실패한 행을 뒤로 미뤄서(백오프) 다음 주기에 같은 행이 맨 앞을 막지 않게 하고,
     * maxRetry 에 도달하면 dead 로 빼서 더 이상 재시도하지 않는다.
     */
    public void recordPublishFailure(LocalDateTime now, int maxRetry, java.time.Duration baseBackoff) {
        this.retryCount++;
        if (this.retryCount >= maxRetry) {
            this.dead = true;
            return;
        }
        long multiplier = 1L << Math.min(this.retryCount - 1, 10); // 1, 2, 4, 8 ... (상한)
        this.nextRetryAt = now.plus(baseBackoff.multipliedBy(multiplier));
    }
}

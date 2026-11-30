package com.company.demo.giftcoupon.domain.entity;

import jakarta.persistence.*;
import lombok.*;

import java.time.LocalDateTime;

@Entity
@Getter
@Table(name = "coupons_coupon",
        uniqueConstraints = @UniqueConstraint(
                name = "uk_coupon_user_promotion",
                columnNames = {"user_id", "promotion_id"}))
@NoArgsConstructor(access = AccessLevel.PROTECTED)
@AllArgsConstructor
@Builder
public class Coupon {

    @Id
    @GeneratedValue(strategy = GenerationType.IDENTITY)
    @Column(name = "coupon_id", nullable = false)
    private Long id;

    @Column(name = "event_id", nullable = true)
    private Long eventId;

    @Column(name = "coupon_code", nullable = true)
    private String code;

    @Column(name = "coupon_used_at", nullable = true)
    private LocalDateTime usedAt;

    @Column(name = "user_id", nullable = false)
    private Long userId;

    @Column(name = "event_type", nullable = true)
    private String eventType;

    @Column(name = "promotion_id", nullable = false)
    private Long promotionId;

//    @Enumerated(EnumType.STRING)
//    @Column(nullable = false)
//    private Status status;
}

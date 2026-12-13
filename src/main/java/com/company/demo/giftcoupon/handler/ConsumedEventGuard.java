package com.company.demo.giftcoupon.handler;

import com.company.demo.common.constant.RedisKey;
import io.micrometer.core.instrument.MeterRegistry;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.data.redis.core.RedisTemplate;
import org.springframework.stereotype.Component;

import java.time.Duration;

/**
 * Kafka 리스너가 같은 이벤트를 두 번 처리하지 않게 막는다 (consumer group 단위).
 *
 * Kafka 는 at-least-once 라서, consumer 를 늘리거나 줄일 때 생기는 리밸런스나 커밋 전 장애 뒤에
 * 이미 처리한 레코드가 다른 인스턴스로 다시 배달될 수 있다. 이력 저장 · 통계 증가 · 알림 발송은
 * 두 번 실행되면 결과가 달라지므로, eventId 를 Redis 에 SET NX 로 먼저 표시한 쪽만 처리한다.
 *
 * - 처리 중 예외가 나면 표시를 지워서, 에러 핸들러의 재시도나 다음 배달이 다시 처리할 수 있게 한다.
 * - Redis 장애로 표시를 못 하면 처리한다 (fail-open). 중복 가능성보다 이벤트 유실을 더 피한다.
 */
@Slf4j
@Component
@RequiredArgsConstructor
public class ConsumedEventGuard {

    private final RedisTemplate<String, String> redisTemplate;
    private final MeterRegistry meterRegistry;

    @Value("${coupon.kafka.consumer.dedup-ttl:P1D}")
    private Duration ttl = Duration.ofDays(1);

    public void runOnce(String group, String eventId, Runnable task) {
        if (eventId == null) {
            task.run();
            return;
        }
        if (!tryAcquire(group, eventId)) {
            log.info("이미 처리된 이벤트라 건너뜀 - group={}, eventId={}", group, eventId);
            meterRegistry.counter("coupon.consumer.duplicate.skipped", "group", group).increment();
            return;
        }
        try {
            task.run();
        } catch (RuntimeException | Error e) {
            release(group, eventId);
            throw e;
        }
    }

    private boolean tryAcquire(String group, String eventId) {
        try {
            Boolean created = redisTemplate.opsForValue().setIfAbsent(key(group, eventId), "1", ttl);
            return !Boolean.FALSE.equals(created);
        } catch (RuntimeException e) {
            log.warn("중복 처리 표시 실패, 그대로 처리함 - group={}, eventId={}, error={}", group, eventId, e.getMessage());
            return true;
        }
    }

    private void release(String group, String eventId) {
        try {
            redisTemplate.delete(key(group, eventId));
        } catch (RuntimeException e) {
            log.warn("중복 처리 표시 해제 실패 - group={}, eventId={}, error={}", group, eventId, e.getMessage());
        }
    }

    private static String key(String group, String eventId) {
        return RedisKey.COUPON_CONSUMED_PREFIX + group + ":" + eventId;
    }
}

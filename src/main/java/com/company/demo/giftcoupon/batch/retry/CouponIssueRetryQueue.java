package com.company.demo.giftcoupon.batch.retry;

import com.company.demo.common.constant.RedisKey;
import jakarta.annotation.PostConstruct;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.core.io.ClassPathResource;
import org.springframework.data.redis.core.RedisTemplate;
import org.springframework.data.redis.core.script.DefaultRedisScript;
import org.springframework.stereotype.Component;

import java.time.Duration;
import java.util.List;

/**
 * Redis 지연 큐.
 * DB 가 안 돼서 저장에 실패한 요청을 DB 가 아닌 Redis 에 맡겨 두었다가,
 * 백오프 시간이 지나면 원래 발급 큐로 되돌려 배치가 평소처럼 다시 처리하게 한다.
 *
 * <pre>
 * 저장 실패 → scheduleRetry()  : 횟수+1, ZSET 에 (지금 + 1·2·4·8·16분) 으로 등록 / 최대 초과 시 DEAD 리스트
 * 스케줄러   → moveDueToRequestQueue() : 시각이 된 건을 ZSET → 발급 큐로 이동
 * </pre>
 */
@Slf4j
@Component
@RequiredArgsConstructor
public class CouponIssueRetryQueue {

    static final int MAX_RETRY = 5;                            // 5번까지 다시 넣고, 6번째 실패에서 DEAD
    static final Duration BASE_BACKOFF = Duration.ofMinutes(1); // 1, 2, 4, 8, 16분
    static final Duration COUNT_TTL = Duration.ofDays(1);       // 하루 동안 실패가 없으면 횟수 HASH 정리

    private final RedisTemplate<String, String> redisTemplate;

    private DefaultRedisScript<Long> scheduleScript;
    private DefaultRedisScript<Long> moveDueScript;

    @PostConstruct
    void initScripts() {
        scheduleScript = new DefaultRedisScript<>();
        scheduleScript.setLocation(new ClassPathResource("scripts/retry_schedule.lua"));
        scheduleScript.setResultType(Long.class);

        moveDueScript = new DefaultRedisScript<>();
        moveDueScript.setLocation(new ClassPathResource("scripts/retry_move_due.lua"));
        moveDueScript.setResultType(Long.class);
    }

    /**
     * @return 이번이 몇 번째 실패인지(1 이상). DEAD 로 보냈으면 -1
     */
    public long scheduleRetry(Long userId, Long promotionId) {
        return scheduleRetry(member(userId, promotionId), System.currentTimeMillis());
    }

    long scheduleRetry(String member, long nowMillis) {
        Long result = redisTemplate.execute(
                scheduleScript,
                List.of(RedisKey.COUPON_ISSUE_RETRY_ZSET_KEY,
                        RedisKey.COUPON_ISSUE_RETRY_COUNT_KEY,
                        RedisKey.COUPON_ISSUE_DEAD_KEY),
                member,
                String.valueOf(nowMillis),
                String.valueOf(BASE_BACKOFF.toMillis()),
                String.valueOf(MAX_RETRY),
                String.valueOf(COUNT_TTL.toSeconds())
        );
        return result == null ? 0L : result;
    }

    /**
     * @return 발급 큐로 옮긴 건수
     */
    public long moveDueToRequestQueue(int limit) {
        return moveDueToRequestQueue(System.currentTimeMillis(), limit);
    }

    long moveDueToRequestQueue(long nowMillis, int limit) {
        Long moved = redisTemplate.execute(
                moveDueScript,
                List.of(RedisKey.COUPON_ISSUE_RETRY_ZSET_KEY, RedisKey.COUPON_REQUEST_QUEUE_KEY),
                String.valueOf(nowMillis),
                String.valueOf(limit)
        );
        return moved == null ? 0L : moved;
    }

    /** 발급 큐와 같은 형식 ("userId:promotionId") 이어야 RedisCouponReader 가 그대로 읽는다 */
    static String member(Long userId, Long promotionId) {
        return userId + ":" + promotionId;
    }
}

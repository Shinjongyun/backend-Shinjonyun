package com.company.demo.giftcoupon.batch.retry;

import com.company.demo.common.constant.RedisKey;
import org.junit.jupiter.api.*;
import org.springframework.data.redis.connection.RedisConnection;
import org.springframework.data.redis.connection.lettuce.LettuceConnectionFactory;
import org.springframework.data.redis.core.RedisTemplate;
import org.springframework.data.redis.serializer.StringRedisSerializer;

import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

/**
 * retry_schedule.lua / retry_move_due.lua 동작 검증.
 * 사전 조건: localhost:6379 Redis. 없으면 skip 된다.
 */
@DisplayName("CouponIssueRetryQueue — Redis 지연 큐 Lua 스크립트")
class CouponIssueRetryQueueRedisTest {

    static LettuceConnectionFactory connectionFactory;
    static RedisTemplate<String, String> redisTemplate;

    CouponIssueRetryQueue queue;

    static final long NOW = 1_000_000_000_000L;
    static final long MIN = 60_000L;

    @BeforeAll
    static void connect() {
        connectionFactory = IsolatedRedis.newFactory(); // DB 15: 캐시된 Spring 컨텍스트의 스케줄러와 분리
        try {
            RedisConnection conn = connectionFactory.getConnection();
            conn.ping();
            conn.close();
        } catch (Exception e) {
            connectionFactory.destroy();
            assumeTrue(false, "localhost:6379 Redis 가 없어 skip 합니다.");
        }
        redisTemplate = new RedisTemplate<>();
        redisTemplate.setConnectionFactory(connectionFactory);
        redisTemplate.setKeySerializer(new StringRedisSerializer());
        redisTemplate.setValueSerializer(new StringRedisSerializer());
        redisTemplate.setHashKeySerializer(new StringRedisSerializer());
        redisTemplate.setHashValueSerializer(new StringRedisSerializer());
        redisTemplate.afterPropertiesSet();
    }

    @AfterAll
    static void disconnect() {
        if (connectionFactory != null) connectionFactory.destroy();
    }

    @BeforeEach
    void setUp() {
        clean();
        queue = new CouponIssueRetryQueue(redisTemplate);
        queue.initScripts();
    }

    @AfterEach
    void tearDown() {
        clean();
    }

    private void clean() {
        redisTemplate.delete(List.of(
                RedisKey.COUPON_ISSUE_RETRY_ZSET_KEY,
                RedisKey.COUPON_ISSUE_RETRY_COUNT_KEY,
                RedisKey.COUPON_ISSUE_DEAD_KEY,
                RedisKey.COUPON_REQUEST_QUEUE_KEY));
    }

    private Double scoreOf(String member) {
        return redisTemplate.opsForZSet().score(RedisKey.COUPON_ISSUE_RETRY_ZSET_KEY, member);
    }

    @Test
    @DisplayName("실패할 때마다 횟수 +1, 다시 처리할 시각이 1·2·4·8·16분 뒤로 늘어난다")
    void schedule_exponentialBackoff() {
        long[] expectedDelayMin = {1, 2, 4, 8, 16};
        for (int i = 0; i < expectedDelayMin.length; i++) {
            long attempt = queue.scheduleRetry("1:100", NOW);
            assertThat(attempt).isEqualTo(i + 1);
            assertThat(scoreOf("1:100")).isEqualTo((double) (NOW + expectedDelayMin[i] * MIN));
        }
        assertThat(redisTemplate.getExpire(RedisKey.COUPON_ISSUE_RETRY_COUNT_KEY)).isPositive();
    }

    @Test
    @DisplayName("최대 재시도(5회)를 넘으면 지연 큐·횟수에서 지우고 DEAD 리스트로 보낸다")
    void schedule_overMax_goesDead() {
        for (int i = 0; i < CouponIssueRetryQueue.MAX_RETRY; i++) {
            queue.scheduleRetry("1:100", NOW);
        }

        long result = queue.scheduleRetry("1:100", NOW);

        assertThat(result).isEqualTo(-1L);
        assertThat(scoreOf("1:100")).isNull();
        assertThat(redisTemplate.opsForHash().get(RedisKey.COUPON_ISSUE_RETRY_COUNT_KEY, "1:100")).isNull();
        assertThat(redisTemplate.opsForList().range(RedisKey.COUPON_ISSUE_DEAD_KEY, 0, -1))
                .containsExactly("1:100");
    }

    @Test
    @DisplayName("시각이 된 건만 발급 큐로 옮기고, 아직인 건은 지연 큐에 남긴다")
    void moveDue_onlyDueItems() {
        queue.scheduleRetry("1:100", NOW);            // NOW + 1분
        queue.scheduleRetry("2:100", NOW + 10 * MIN); // NOW + 11분

        long moved = queue.moveDueToRequestQueue(NOW + 2 * MIN, 100);

        assertThat(moved).isEqualTo(1);
        assertThat(redisTemplate.opsForList().range(RedisKey.COUPON_REQUEST_QUEUE_KEY, 0, -1))
                .containsExactly("1:100");                 // Reader 가 그대로 읽는 "userId:promotionId" 형식
        assertThat(scoreOf("1:100")).isNull();
        assertThat(scoreOf("2:100")).isNotNull();
    }

    @Test
    @DisplayName("발급 큐로 옮겨도 횟수는 유지 → 다시 실패하면 다음 백오프 단계로 이어진다")
    void moveDue_keepsCount() {
        queue.scheduleRetry("1:100", NOW);
        queue.moveDueToRequestQueue(NOW + 2 * MIN, 100);

        long attempt = queue.scheduleRetry("1:100", NOW + 2 * MIN);

        assertThat(attempt).isEqualTo(2);
        assertThat(scoreOf("1:100")).isEqualTo((double) (NOW + 2 * MIN + 2 * MIN));
    }

    @Test
    @DisplayName("limit 만큼만 옮긴다")
    void moveDue_respectsLimit() {
        for (int i = 1; i <= 5; i++) {
            queue.scheduleRetry(i + ":100", NOW);
        }

        long moved = queue.moveDueToRequestQueue(NOW + 2 * MIN, 3);

        assertThat(moved).isEqualTo(3);
        assertThat(redisTemplate.opsForZSet().size(RedisKey.COUPON_ISSUE_RETRY_ZSET_KEY)).isEqualTo(2);
    }
}

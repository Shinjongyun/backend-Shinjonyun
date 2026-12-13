package com.company.demo.giftcoupon.handler;

import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.data.redis.RedisConnectionFailureException;
import org.springframework.data.redis.core.RedisTemplate;
import org.springframework.data.redis.core.ValueOperations;

import java.time.Duration;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.*;

@DisplayName("ConsumedEventGuard: Kafka 리스너 중복 처리 방지")
class ConsumedEventGuardTest {

    private static final String GROUP = "stats-service";
    private static final String KEY = "coupon:consumed:stats-service:evt-1";

    private RedisTemplate<String, String> redisTemplate;
    private ValueOperations<String, String> ops;
    private SimpleMeterRegistry meterRegistry;
    private ConsumedEventGuard guard;
    private final AtomicInteger runs = new AtomicInteger();

    @BeforeEach
    @SuppressWarnings("unchecked")
    void setUp() {
        redisTemplate = mock(RedisTemplate.class);
        ops = mock(ValueOperations.class);
        when(redisTemplate.opsForValue()).thenReturn(ops);
        meterRegistry = new SimpleMeterRegistry();
        guard = new ConsumedEventGuard(redisTemplate, meterRegistry);
    }

    @Test
    @DisplayName("처음 온 이벤트는 처리한다")
    void 처음_이벤트는_처리() {
        when(ops.setIfAbsent(eq(KEY), eq("1"), any(Duration.class))).thenReturn(true);

        guard.runOnce(GROUP, "evt-1", runs::incrementAndGet);

        assertThat(runs.get()).isEqualTo(1);
    }

    @Test
    @DisplayName("이미 표시된 이벤트는 건너뛰고 skip 카운터를 올린다")
    void 중복_이벤트는_건너뜀() {
        when(ops.setIfAbsent(eq(KEY), eq("1"), any(Duration.class))).thenReturn(false);

        guard.runOnce(GROUP, "evt-1", runs::incrementAndGet);

        assertThat(runs.get()).isZero();
        assertThat(meterRegistry.counter("coupon.consumer.duplicate.skipped", "group", GROUP).count()).isEqualTo(1.0);
    }

    @Test
    @DisplayName("처리 중 예외가 나면 표시를 지우고 예외를 그대로 던진다 (재시도 시 다시 처리)")
    void 실패하면_표시_해제() {
        when(ops.setIfAbsent(eq(KEY), eq("1"), any(Duration.class))).thenReturn(true);

        assertThatThrownBy(() -> guard.runOnce(GROUP, "evt-1", () -> { throw new IllegalStateException("boom"); }))
                .isInstanceOf(IllegalStateException.class);

        verify(redisTemplate).delete(KEY);
    }

    @Test
    @DisplayName("Redis 장애로 표시를 못 하면 그대로 처리한다 (fail-open)")
    void 레디스_장애면_처리() {
        when(ops.setIfAbsent(anyString(), anyString(), any(Duration.class)))
                .thenThrow(new RedisConnectionFailureException("down"));

        guard.runOnce(GROUP, "evt-1", runs::incrementAndGet);

        assertThat(runs.get()).isEqualTo(1);
    }

    @Test
    @DisplayName("eventId 가 없으면 중복 판단 없이 처리한다")
    void eventId_없으면_처리() {
        guard.runOnce(GROUP, null, runs::incrementAndGet);

        assertThat(runs.get()).isEqualTo(1);
        verifyNoInteractions(ops);
    }
}

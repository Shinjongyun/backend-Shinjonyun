package com.company.demo.giftcoupon.batch.retry;

import org.springframework.data.redis.connection.RedisStandaloneConfiguration;
import org.springframework.data.redis.connection.lettuce.LettuceConnectionFactory;

/**
 * Spring 컨텍스트 없이 Redis 를 직접 쓰는 테스트용 연결.
 *
 * 같은 JVM 에 캐시된 {@code @SpringBootTest} 컨텍스트들은 실제 발급 스케줄러(1초)와 지연 큐 이동 스케줄러(10초)를 띄운 채로
 * DB 0 의 발급 큐 · 지연 큐를 계속 읽는다. 이 테스트들이 같은 키를 DB 0 에서 쓰면 요청을 빼앗겨 결과가 흔들리므로,
 * 앱이 쓰지 않는 DB 번호로 분리한다.
 */
final class IsolatedRedis {

    static final String HOST = "localhost";
    static final int PORT = 6379;
    static final int DATABASE = 15;

    private IsolatedRedis() {}

    static LettuceConnectionFactory newFactory() {
        RedisStandaloneConfiguration config = new RedisStandaloneConfiguration(HOST, PORT);
        config.setDatabase(DATABASE);
        LettuceConnectionFactory factory = new LettuceConnectionFactory(config);
        factory.afterPropertiesSet();
        return factory;
    }
}

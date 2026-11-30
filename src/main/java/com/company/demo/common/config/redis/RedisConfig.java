package com.company.demo.common.config.redis;

import jakarta.annotation.PostConstruct;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.Primary;
import org.springframework.data.redis.connection.RedisConnectionFactory;
import org.springframework.data.redis.connection.RedisStandaloneConfiguration;
import org.springframework.data.redis.connection.lettuce.LettuceClientConfiguration;
import org.springframework.data.redis.connection.lettuce.LettuceConnectionFactory;
import org.springframework.data.redis.core.RedisTemplate;
import org.springframework.data.redis.serializer.GenericJackson2JsonRedisSerializer;
import org.springframework.data.redis.serializer.StringRedisSerializer;

import java.time.Duration;

@Configuration
@Slf4j
public class RedisConfig {

    @Value("${spring.data.redis.host}")
    private String host;

    @Value("${spring.data.redis.port:6379}")
    private int port;

    // 운영(ElastiCache 등)은 SSL. 로컬/테스트 Redis 는 application-test.yml 에서 false 로 끈다
    @Value("${spring.data.redis.ssl.enabled:true}")
    private boolean sslEnabled;

    @PostConstruct
    public void init() {
        log.info("Redis Host: {}", host);
        log.info("Redis Port: {}", port);
    }

    @Bean
    public RedisConnectionFactory redisConnectionFactory() {
        RedisStandaloneConfiguration config = new RedisStandaloneConfiguration(host, port);

        LettuceClientConfiguration.LettuceClientConfigurationBuilder builder = LettuceClientConfiguration.builder();
        if (sslEnabled) {
            builder.useSsl();
        }
        LettuceClientConfiguration clientConfig = builder.build();

        return new LettuceConnectionFactory(config, clientConfig);
    }

    // redis-cli로 사람이 읽을 수 있게: String <-> String
    @Bean("customStringRedisTemplate")
    @Primary
    public RedisTemplate<String, String> stringTemplate(RedisConnectionFactory cf) {
        RedisTemplate<String, String> t = new RedisTemplate<>();
        t.setConnectionFactory(cf);

        StringRedisSerializer s = new StringRedisSerializer();
        t.setKeySerializer(s);
        t.setValueSerializer(s);
        t.setHashKeySerializer(s);
        t.setHashValueSerializer(s);

        t.afterPropertiesSet();
        return t;
    }

    // Object는 JSON으로 저장: redis-cli에서도 JSON 문자열로 확인 가능
    @Bean("objectRedisTemplate")
    public RedisTemplate<String, Object> redisTemplate(RedisConnectionFactory cf) {
        RedisTemplate<String, Object> t = new RedisTemplate<>();
        t.setConnectionFactory(cf);

        StringRedisSerializer stringSerializer = new StringRedisSerializer();
        GenericJackson2JsonRedisSerializer jsonSerializer = new GenericJackson2JsonRedisSerializer();

        t.setKeySerializer(stringSerializer);
        t.setHashKeySerializer(stringSerializer);
        t.setValueSerializer(jsonSerializer);
        t.setHashValueSerializer(jsonSerializer);

        t.afterPropertiesSet();
        return t;
    }
}

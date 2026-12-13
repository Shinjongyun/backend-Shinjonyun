package com.company.demo.giftcoupon.batch.queue;

import com.company.demo.common.constant.RedisKey;
import com.company.demo.common.response.error.ErrorCode;
import com.company.demo.giftcoupon.exception.CouponIssueException;
import jakarta.annotation.PostConstruct;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.core.io.ClassPathResource;
import org.springframework.dao.DataAccessException;
import org.springframework.data.redis.core.RedisTemplate;
import org.springframework.data.redis.core.script.DefaultRedisScript;
import org.springframework.stereotype.Component;
import org.springframework.util.StreamUtils;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;

@Slf4j
@Component
@RequiredArgsConstructor
public class CouponRequestRedisQueue {

    private final RedisTemplate<String, String> redisTemplate;
    /** 누적 발급 한도. 부하 테스트에서는 설정으로 크게 잡는다 (기본 100) */
    @Value("${coupon.issue.max-total:100}")
    private int maxTotal = 100;
    private static final String LUA_SCRIPT_PATH = "scripts/push_if_under_limit.lua";
    private DefaultRedisScript<Long> pushIfUnderLimitScript;

    /**
     * 스크립트를 기동 시 한 번만 읽어 문자열로 보관한다.
     * setLocation(Resource)을 쓰면 실행마다 synchronized 블록 안에서 파일 변경 여부(lastModified)를
     * 디스크에서 확인하므로, 동시 요청이 이 락에서 직렬화되어 지연이 커진다.
     */
    @PostConstruct
    public void initScript() {
        try {
            String script = StreamUtils.copyToString(
                    new ClassPathResource(LUA_SCRIPT_PATH).getInputStream(), StandardCharsets.UTF_8);
            pushIfUnderLimitScript = new DefaultRedisScript<>(script, Long.class);
        } catch (IOException e) {
            throw new UncheckedIOException("Lua 스크립트 로드 실패: " + LUA_SCRIPT_PATH, e);
        }
    }

    /**
     * 누적 접수 수가 maxTotal 미만이면 userId를 push
     * @param userId 유저 아이디
     * @return 성공 여부
     */
    public void tryPush(String userId, String promotionId) { // TODO: addUserToQueue 이름의 명확화, void말고 enum을 사용해서 결과 상태 반환 고려
        try {
            String value = userId + ":" + promotionId;
            Long result = redisTemplate.execute(
                    pushIfUnderLimitScript,
                    Arrays.asList(
                            RedisKey.COUPON_REQUEST_QUEUE_KEY,   // KEYS[1]
                            RedisKey.COUPON_TOTAL_COUNT_KEY,     // KEYS[2]
                            RedisKey.COUPON_USER_GUARD_PREFIX    // KEYS[3]
                    ),
                    String.valueOf(maxTotal),                    // ARGV[1]: maxTotal
                    value                 // ARGV[2]:  userId + promotionId 문자열
            );
            log.debug("Lua result={}, userId={}", result, userId);

            // Lua 스크립트 반환값에 따라 분기
            if (Long.valueOf(1).equals(result)) {
                return; // 성공
            } else if (Long.valueOf(0).equals(result)) {
                // 100개 초과로 인해 push 실패한 경우
                throw new CouponIssueException(ErrorCode.COUPON_ISSUANCE_CLOSED);
            } else if (Long.valueOf(-1).equals(result)) {
                throw new CouponIssueException(ErrorCode.DUPLICATE_USER_REQUEST); // 중복 유저
            } else {
                // Lua 스크립트가 예상치 못한 값을 반환한 경우
                log.error("Unexpected script result: {}", result);
                throw new CouponIssueException(ErrorCode.COUPON_REDIS_FAILED);
            }
        } catch (DataAccessException e) {
            // Redis 연결 실패, 스크립트 로드 실패 등 시스템 오류
            log.error("Redis operation failed", e);
            throw new CouponIssueException(ErrorCode.REDIS_CONNECTION_FAILED);
        }

    }
}
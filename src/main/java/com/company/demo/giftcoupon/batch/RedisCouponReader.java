package com.company.demo.giftcoupon.batch;

import com.company.demo.common.constant.RedisKey;
import com.company.demo.common.response.error.ErrorCode;
import com.company.demo.giftcoupon.batch.exception.RetryInfraException;
import com.company.demo.giftcoupon.batch.exception.SkipDataException;
import jakarta.annotation.PostConstruct;
import lombok.RequiredArgsConstructor;
import org.springframework.batch.item.ItemReader;
import org.springframework.core.io.ClassPathResource;
import org.springframework.data.redis.RedisConnectionFailureException;
import org.springframework.data.redis.core.RedisTemplate;
import org.springframework.data.redis.core.script.DefaultRedisScript;
import org.springframework.stereotype.Component;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;


@Component
@RequiredArgsConstructor
public class RedisCouponReader implements ItemReader<CouponIssueInput> {

    private final RedisTemplate<String, String> redisTemplate;
    private static final String LUA_SCRIPT_PATH = "scripts/coupon_pop.lua";
    private final List<String> buffer = new ArrayList<>();
    private int cursor = 0;
    private final int BATCH_SIZE = 100;

    private DefaultRedisScript<List> luaPopScript;

    @PostConstruct
    public void initLuaScript() throws IOException {
        luaPopScript = new DefaultRedisScript<>();
        luaPopScript.setLocation(new ClassPathResource(LUA_SCRIPT_PATH));
        luaPopScript.setResultType(List.class);
    }

    /**
     *
     * 1. chunkSize=10, pop=1
     * 이러한 1개씩 pop하고 10개씩 read
     * Redis 접근 10번
     *
     * 2. chunkSize=10, pop=10
     * 10개씩 pop하고 10개씩 read
     * Redis 접근 1번
     *
     */
    @Override
    public CouponIssueInput read() {
        try {
            if (cursor >= buffer.size()) {
                buffer.clear();
                cursor = 0;

                List<String> result = (List<String>) redisTemplate.execute(
                        luaPopScript,
                        Collections.singletonList(RedisKey.COUPON_REQUEST_QUEUE_KEY),
                        String.valueOf(BATCH_SIZE)
                );

                if (result != null) {
                    buffer.addAll(result);
                }

                if (buffer.isEmpty()) return null;
            }

            String raw = buffer.get(cursor++); // "userId:promotionId"
            String[] parts = raw.split(":");
            if (parts.length != 2) {
                throw new SkipDataException(ErrorCode.INVALID_FORMAT);
            }

            return new CouponIssueInput(parts[0], parts[1]);

        } catch (SkipDataException e) {
            throw e;
        } catch (RedisConnectionFailureException e) {
            throw new RetryInfraException(ErrorCode.REDIS_CONNECTION_FAILED);
        } catch (Exception e) {
            throw new RetryInfraException(ErrorCode.COUPON_REDIS_FAILED);
        }
    }
}
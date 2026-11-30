-- scripts/retry_schedule.lua
-- retry 를 다 쓰고도 저장에 실패한 발급 요청을 지연 큐에 넣는다. (횟수 증가 + 백오프 + DEAD 판정을 원자적으로)
--
-- KEYS[1] = 재시도 대기 ZSET   (coupon:issue:retry)
-- KEYS[2] = 재시도 횟수 HASH   (coupon:issue:retry:count)
-- KEYS[3] = DEAD LIST          (coupon:issue:dead)
-- ARGV[1] = member             ("userId:promotionId", 발급 큐와 같은 형식)
-- ARGV[2] = now (epoch ms)
-- ARGV[3] = base backoff (ms)  → 1, 2, 4, 8 ... 배
-- ARGV[4] = max retry          → 이 횟수를 넘으면 DEAD
-- ARGV[5] = 횟수 HASH TTL (초)  → 실패가 한동안 없으면 HASH 전체가 정리된다
--
-- return: 이번이 몇 번째 실패인지(1 이상) / DEAD 로 보냈으면 -1

local count = redis.call('HINCRBY', KEYS[2], ARGV[1], 1)
redis.call('EXPIRE', KEYS[2], tonumber(ARGV[5]))

if count > tonumber(ARGV[4]) then
    redis.call('HDEL', KEYS[2], ARGV[1])
    redis.call('ZREM', KEYS[1], ARGV[1])
    redis.call('RPUSH', KEYS[3], ARGV[1])
    return -1
end

local delay = tonumber(ARGV[3]) * math.pow(2, count - 1)
local score = math.floor(tonumber(ARGV[2]) + delay)
redis.call('ZADD', KEYS[1], score, ARGV[1])
return count

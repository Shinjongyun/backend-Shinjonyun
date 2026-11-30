-- scripts/retry_move_due.lua
-- 다시 처리할 시각이 된 요청을 지연 큐에서 꺼내 원래 발급 큐에 넣는다.
-- 꺼내기(ZREM)와 넣기(RPUSH)가 한 스크립트 안에서 일어나므로, 서버가 여러 대여도 같은 건을 두 번 옮기지 않는다.
--
-- KEYS[1] = 재시도 대기 ZSET (coupon:issue:retry)
-- KEYS[2] = 발급 요청 큐 LIST (coupon:request:queue)
-- ARGV[1] = now (epoch ms)
-- ARGV[2] = 한 번에 옮길 최대 건수
--
-- return: 옮긴 건수
--
-- 발급 카운터(coupon:request:count)와 유저 중복 키(coupon:user:*)는 건드리지 않는다.
-- 이미 처음 요청할 때 반영된 값이라, 재시도는 수량 제한/중복 검사를 다시 거치지 않는다.

local due = redis.call('ZRANGEBYSCORE', KEYS[1], '-inf', ARGV[1], 'LIMIT', 0, tonumber(ARGV[2]))
for _, member in ipairs(due) do
    redis.call('ZREM', KEYS[1], member)
    redis.call('RPUSH', KEYS[2], member)
end
return #due

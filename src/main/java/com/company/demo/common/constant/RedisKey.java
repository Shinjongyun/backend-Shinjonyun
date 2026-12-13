package com.company.demo.common.constant;

public final class RedisKey {

    private static final String COUPON_TAG = "coupon";

    public static final String COUPON_REQUEST_QUEUE_KEY =
            COUPON_TAG + ":request:queue";

    public static final String COUPON_ISSUED_SET_KEY =
            COUPON_TAG + ":issued";

    public static final String COUPON_TOTAL_COUNT_KEY =
            COUPON_TAG + ":request:count";

    public static final String COUPON_USER_GUARD_PREFIX =
            COUPON_TAG + ":user:";

    /** 재시도 대기 (ZSET). member = "userId:promotionId", score = 다시 처리할 시각(epoch ms) */
    public static final String COUPON_ISSUE_RETRY_ZSET_KEY =
            COUPON_TAG + ":issue:retry";

    /** 재시도 횟수 (HASH). field = "userId:promotionId", value = 실패 횟수 */
    public static final String COUPON_ISSUE_RETRY_COUNT_KEY =
            COUPON_TAG + ":issue:retry:count";

    /** 최대 재시도 초과 (LIST). 사람이 확인해야 하는 건 */
    public static final String COUPON_ISSUE_DEAD_KEY =
            COUPON_TAG + ":issue:dead";

    /** Kafka 리스너 중복 처리 방지 (STRING, TTL). key = prefix + consumerGroup + ":" + eventId */
    public static final String COUPON_CONSUMED_PREFIX =
            COUPON_TAG + ":consumed:";

    private RedisKey() {}
}

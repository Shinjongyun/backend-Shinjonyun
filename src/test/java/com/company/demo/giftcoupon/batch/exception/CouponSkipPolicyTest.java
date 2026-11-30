package com.company.demo.giftcoupon.batch.exception;

import com.company.demo.common.response.error.ErrorCode;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.batch.core.step.skip.SkipLimitExceededException;

import static com.company.demo.giftcoupon.batch.exception.CouponSkipPolicy.LIMITED_SKIP_LIMIT;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

@DisplayName("CouponSkipPolicy — DB 쓰기 실패는 한도 없이, 데이터·Redis 오류는 Step 마다 30건까지")
class CouponSkipPolicyTest {

    private CouponSkipPolicy policy;

    @BeforeEach
    void setUp() {
        policy = new CouponSkipPolicy();
        policy.beforeStep(null);
    }

    private static RetryInfraException dbWriteFailure() {
        return new RetryInfraException(ErrorCode.DB_CONNECTION_FAILED);
    }

    @Test
    @DisplayName("Writer 의 DB 쓰기 실패는 skip 수와 상관없이 항상 skip (지연 큐로 넘어감)")
    void dbWriteFailureIsAlwaysSkipped() {
        for (long i = 0; i < 1_000; i++) {
            assertThat(policy.shouldSkip(dbWriteFailure(), i)).isTrue();
        }
        // DB 쓰기 실패는 한도에 세지 않으므로 데이터 오류는 여전히 30건 skip 가능
        for (int i = 0; i < LIMITED_SKIP_LIMIT; i++) {
            assertThat(policy.shouldSkip(new SkipDataException(ErrorCode.INVALID_FORMAT), 1_000 + i)).isTrue();
        }
    }

    @Test
    @DisplayName("데이터 오류 · 중복 발급 · Redis 오류는 합쳐서 30건까지, 31번째에 SkipLimitExceededException")
    void limitedErrorsShareLimit() {
        for (int i = 0; i < 10; i++) assertThat(policy.shouldSkip(new SkipDataException(ErrorCode.INVALID_FORMAT), i)).isTrue();
        for (int i = 0; i < 10; i++) assertThat(policy.shouldSkip(new DataIntegritySkipException(ErrorCode.DATA_INTEGRITY_VIOLATION), i)).isTrue();
        for (int i = 0; i < 10; i++) assertThat(policy.shouldSkip(new RetryInfraException(ErrorCode.REDIS_CONNECTION_FAILED), i)).isTrue();

        assertThatThrownBy(() -> policy.shouldSkip(new SkipDataException(ErrorCode.INVALID_FORMAT), 30))
                .isInstanceOf(SkipLimitExceededException.class);
        // DB 쓰기 실패는 한도를 넘은 뒤에도 skip
        assertThat(policy.shouldSkip(dbWriteFailure(), 31)).isTrue();
    }

    @Test
    @DisplayName("skipCount 가 음수인 호출(분류만 묻는 호출)은 한도에 세지 않는다")
    void classificationCallIsNotCounted() {
        for (int i = 0; i < 100; i++) {
            assertThat(policy.shouldSkip(new SkipDataException(ErrorCode.INVALID_FORMAT), -1)).isTrue();
        }
        for (int i = 0; i < LIMITED_SKIP_LIMIT; i++) {
            assertThat(policy.shouldSkip(new SkipDataException(ErrorCode.INVALID_FORMAT), i)).isTrue();
        }
    }

    @Test
    @DisplayName("Step 이 새로 시작하면 한도 카운터가 0 으로 돌아간다")
    void resetOnBeforeStep() {
        for (int i = 0; i < LIMITED_SKIP_LIMIT; i++) policy.shouldSkip(new SkipDataException(ErrorCode.INVALID_FORMAT), i);
        policy.beforeStep(null);
        assertThat(policy.shouldSkip(new SkipDataException(ErrorCode.INVALID_FORMAT), 0)).isTrue();
    }

    @Test
    @DisplayName("다른 예외는 skip 하지 않고, 감싸진 예외는 원인을 보고 판단한다")
    void otherAndWrappedExceptions() {
        assertThat(policy.shouldSkip(new IllegalStateException("x"), 0)).isFalse();
        assertThat(policy.shouldSkip(new RuntimeException("wrapped", dbWriteFailure()), 0)).isTrue();
    }
}

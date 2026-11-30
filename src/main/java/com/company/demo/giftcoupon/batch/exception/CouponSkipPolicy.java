package com.company.demo.giftcoupon.batch.exception;

import com.company.demo.common.response.error.ErrorCode;
import lombok.extern.slf4j.Slf4j;
import org.springframework.batch.core.StepExecution;
import org.springframework.batch.core.StepExecutionListener;
import org.springframework.batch.core.step.skip.SkipLimitExceededException;
import org.springframework.batch.core.step.skip.SkipPolicy;
import org.springframework.stereotype.Component;

import java.util.concurrent.atomic.AtomicLong;

/**
 * 쿠폰 발급 Step 의 skip 정책.
 *
 * <ul>
 *   <li>Writer 의 DB 쓰기 실패({@code RetryInfraException(DB_CONNECTION_FAILED)}): 한도 없이 skip.
 *       {@link CouponSkipListener} 가 Redis 지연 큐로 넘기므로 버려지는 것이 아니다.
 *       한도에 넣으면 DB 장애 중 30건을 넘는 순간 Step 이 실패하고, Redis 에서 이미 꺼낸 chunk 가 유실된다
 *       (RealDbOutageSqlCountTest B 시나리오에서 실측).</li>
 *   <li>데이터 오류({@link SkipDataException}, {@link DataIntegritySkipException}) 와 그 밖의 {@link RetryInfraException}
 *       (Reader 의 Redis 오류 등): Step 실행마다 합쳐서 {@value #LIMITED_SKIP_LIMIT}건까지 skip.
 *       Redis 오류를 한도 없이 skip 하면 Redis 장애 동안 Reader 가 끝없이 다시 읽으므로 한도를 둔다.</li>
 *   <li>그 밖의 예외: skip 하지 않는다 (Step 실패).</li>
 * </ul>
 *
 * Spring Batch 가 넘기는 skipCount 는 모든 skip 의 합이라 DB 쓰기 실패까지 섞이므로, 한도 대상은 직접 센다.
 * skipCount 가 음수인 호출은 skip 가능 여부만 묻는 것이라 세지 않는다.
 * Step 이 시작될 때마다({@link #beforeStep}) 0 으로 되돌린다.
 */
@Slf4j
@Component
public class CouponSkipPolicy implements SkipPolicy, StepExecutionListener {

    public static final int LIMITED_SKIP_LIMIT = 30;

    private final AtomicLong limitedSkips = new AtomicLong();

    @Override
    public void beforeStep(StepExecution stepExecution) {
        limitedSkips.set(0);
    }

    @Override
    public boolean shouldSkip(Throwable t, long skipCount) throws SkipLimitExceededException {
        Throwable e = unwrap(t);

        if (isDbWriteFailure(e)) {
            return true; // 지연 큐로 넘어가므로 한도 없음
        }
        if (!(e instanceof SkipDataException || e instanceof DataIntegritySkipException || e instanceof RetryInfraException)) {
            return false;
        }
        if (skipCount < 0) {
            return true; // 분류만 묻는 호출
        }
        long next = limitedSkips.incrementAndGet();
        if (next > LIMITED_SKIP_LIMIT) {
            limitedSkips.decrementAndGet();
            throw new SkipLimitExceededException(LIMITED_SKIP_LIMIT, t);
        }
        return true;
    }

    static boolean isDbWriteFailure(Throwable e) {
        return e instanceof RetryInfraException r && r.getErrorCode() == ErrorCode.DB_CONNECTION_FAILED;
    }

    /** Spring Batch 가 감싼 예외(ForceRollbackForWriteSkipException 등)에서 우리 예외를 찾는다 */
    private static Throwable unwrap(Throwable t) {
        for (Throwable c = t; c != null; c = c.getCause()) {
            if (c instanceof SkipDataException || c instanceof DataIntegritySkipException || c instanceof RetryInfraException) {
                return c;
            }
            if (c.getCause() == c) break;
        }
        return t;
    }
}

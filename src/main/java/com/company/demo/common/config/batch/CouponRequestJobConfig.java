package com.company.demo.common.config.batch;

import com.company.demo.giftcoupon.batch.*;
import com.company.demo.giftcoupon.batch.exception.CouponSkipListener;
import com.company.demo.giftcoupon.batch.exception.CouponSkipPolicy;
import com.company.demo.giftcoupon.batch.exception.SkipDataException;
import lombok.RequiredArgsConstructor;
import org.springframework.batch.core.Step;
import org.springframework.batch.core.StepExecutionListener;
import org.springframework.batch.core.job.builder.JobBuilder;
import org.springframework.batch.core.repository.JobRepository;
import org.springframework.batch.core.step.builder.StepBuilder;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.batch.core.Job;
import org.springframework.transaction.PlatformTransactionManager;

@Configuration
@RequiredArgsConstructor
public class CouponRequestJobConfig {
    private final RedisCouponReader redisCouponReader;
    private final CouponIssueProcessor couponIssueProcessor;
    private final CouponIssuedWriter couponIssuedWriter;
    private final JobRepository jobRepository;
    private final PlatformTransactionManager transactionManager;
    private final CouponSkipListener couponSkipListener;
    private final CouponSkipPolicy couponSkipPolicy;

    @Bean
    public Job couponIssueJob() {
        return new JobBuilder("couponIssueJob", jobRepository)
                .start(couponIssueStep())
                .build();
    }

    @Bean
    public Step couponIssueStep() {
        return new StepBuilder("couponIssueStep", jobRepository)
                .<CouponIssueInput, ProcessedCouponData>chunk(100, transactionManager)
                .reader(redisCouponReader)
                .processor(couponIssueProcessor)
                .writer(couponIssuedWriter)
                .faultTolerant()

                // Step 수준 retry 는 쓰지 않는다.
                // Spring Batch 5.2 는 쓰기 retry 상태의 키로 Chunk 를 쓰는데, retry 를 다 쓰고 scan 으로 넘어갈 때
                // Chunk 의 hashCode 가 바뀌어(busy/skips) "cache key has changed" 로 Step 이 실패하고,
                // Redis 에서 이미 꺼낸 chunk 가 유실된다 (RealDbOutageSqlCountTest B 시나리오에서 실측).
                // 인프라성 예외(RetryInfraException)는 skip → CouponSkipListener 가 Redis 지연 큐로 넘겨 백오프 재시도한다.
                //
                // skip 규칙은 CouponSkipPolicy 에 있다 (skip()/skipLimit() 대신):
                //  - Writer 의 DB 쓰기 실패: 한도 없이 skip (지연 큐로 넘어가므로 버리는 게 아님)
                //  - 데이터 오류(SkipDataException, DataIntegritySkipException) · Reader 의 Redis 오류: Step 마다 합쳐 30건까지
                .skipPolicy(couponSkipPolicy)
                .listener(couponSkipListener)
                .noRollback(SkipDataException.class)

                // Step 시작마다 한도 카운터 초기화. 반환 타입이 SimpleStepBuilder 라 fault-tolerant 설정 뒤에 둔다
                .listener((StepExecutionListener) couponSkipPolicy)
                .build();
    }
}
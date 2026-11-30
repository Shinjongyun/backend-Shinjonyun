package com.company.demo.giftcoupon.batch.exception;

import com.company.demo.common.response.error.ErrorCode;
import com.company.demo.common.response.exception.BusinessException;

/**
 * writer 에서 DB 제약 위반(유니크 키 중복 등)이 난 경우.
 * 다시 시도해도 똑같이 실패하므로 retry 하지 않고 skip 한다.
 *
 * SkipDataException 과 분리한 이유: SkipDataException 은 noRollback 대상인데,
 * INSERT 가 실패한 JPA 트랜잭션은 rollback-only 가 되므로 반드시 롤백해야 한다.
 * (롤백 → Spring Batch scan 모드에서 한 건씩 다시 써서 중복 건만 skip)
 */
public class DataIntegritySkipException extends BusinessException {
    public DataIntegritySkipException(ErrorCode errorCode) {
        super(errorCode);
    }
}

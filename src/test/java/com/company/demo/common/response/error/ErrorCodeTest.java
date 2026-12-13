package com.company.demo.common.response.error;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;

@DisplayName("ErrorCode 열거형 테스트")
class ErrorCodeTest {

    @DisplayName("에러코드의 속성값이 올바른지 확인")
    @ParameterizedTest(name = "{0} - status: {1}, code: {2}")
    @MethodSource("errorCodeTestData")
    void 에러코드_속성값_검증(ErrorCode errorCode, int expectedStatus, String expectedCode, String expectedMessage) {
        // then
        assertThat(errorCode.getStatus()).isEqualTo(expectedStatus);
        assertThat(errorCode.getCode()).isEqualTo(expectedCode);
        assertThat(errorCode.getMessage()).isEqualTo(expectedMessage);
    }

    // error 열거형을 추가할때마다 아래에 더하면 됨 (빠뜨리면 에러코드_완전성_검증 이 실패한다)
    static Stream<Arguments> errorCodeTestData() {
        return Stream.of(
                Arguments.of(ErrorCode.UNEXPECTED, -1, "-1", "Unexpected exception occurred"),
                Arguments.of(ErrorCode.INVALID_INPUT_VALUE, 400, "C004", "Invalid Input Value"),
                Arguments.of(ErrorCode.METHOD_NOT_ALLOWED, 405, "C005", "Method not allowed"),
                Arguments.of(ErrorCode.NOTIFICATION_SEND_FAILED, 500, "C006", "[ERROR] 사용자 알림 전송에 실패했습니다."),
                Arguments.of(ErrorCode.SSE_SEND_FAILED, 500, "C006", "[ERROR] SSE 전송과 연결에 실패했습니다"),
                Arguments.of(ErrorCode.COUPON_ISSUANCE_CLOSED, 429, "C006", "Coupon Issuance is closed"),
                Arguments.of(ErrorCode.COUPON_REDIS_FAILED, 500, "C007", "Coupon Issuance Redis result is invalid"),
                Arguments.of(ErrorCode.REDIS_CONNECTION_FAILED, 501, "C008", "Redis connection failed"),
                Arguments.of(ErrorCode.COUPON_SERIALIZATION_FAILED, 500, "C009", "Outbox event failed serialization"),
                Arguments.of(ErrorCode.DUPLICATE_USER_REQUEST, 502, "C010", "User is duplicated"),
                Arguments.of(ErrorCode.NOT_FOUND_FCMTOKEN, 404, "C011", "[ERROR] 사용자의 FCMTOKEN을 확인할 수 없습니다."),
                Arguments.of(ErrorCode.NOT_FOUND_USER, 404, "C012", "[ERROR] 아이디에 해당하는 사용자를 찾을 수 없습니다."),
                Arguments.of(ErrorCode.INVALID_COUPON_ID, 400, "C013", "[ERROR] 아이디에 해당하는 쿠폰을 찾을 수 없습니다."),
                Arguments.of(ErrorCode.INVALID_FORMAT, 400, "C014", "유효하지 않은 데이터 포맷입니다."),
                Arguments.of(ErrorCode.BUSINESS_RULE, 500, "C015", "중복발급으로 인한 오류입니다."),
                Arguments.of(ErrorCode.DB_CONNECTION_FAILED, 500, "C016", "일시적인 데이터 베이스 오류입니다."),
                Arguments.of(ErrorCode.OUTBOX_TEMPORARY, 500, "C015", "아웃박스 테이블에서 발생한 오류입니다."),
                Arguments.of(ErrorCode.DATA_INTEGRITY_VIOLATION, 409, "C017", "중복 발급 등 데이터 무결성 제약 위반입니다.")
        );
    }

    @Test
    @DisplayName("API 에러코드 스펙의 안전성 검증: 모든 에러코드가 속성값 검증 데이터에 포함돼 있다")
    void 에러코드_완전성_검증() {
        // given
        ErrorCode[] tested = errorCodeTestData()
                .map(args -> (ErrorCode) args.get()[0])
                .toArray(ErrorCode[]::new);

        // when & then: 새 에러코드를 추가하고 위 데이터에 넣지 않으면 실패한다
        assertThat(tested)
                .doesNotHaveDuplicates()
                .containsExactlyInAnyOrder(ErrorCode.values());
    }
}

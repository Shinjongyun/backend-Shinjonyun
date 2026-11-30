package com.company.demo.common.report;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.LocalDateTime;
import java.time.format.DateTimeFormatter;

/** 테스트 지표 리포트를 build/reports 아래 마크다운으로 저장한다. */
public final class ReportFiles {

    public static final Path SKIP_RETRY_DIR = Path.of("build", "reports", "skip-retry");

    private ReportFiles() {}

    public static Path save(Path dir, String fileName, String markdown) {
        try {
            Files.createDirectories(dir);
            Path file = dir.resolve(fileName);
            Files.writeString(file, markdown, StandardCharsets.UTF_8);
            return file.toAbsolutePath();
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    public static String generatedAt() {
        return "생성: " + LocalDateTime.now().format(DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss"));
    }

    /** 개선 효과 표기: +90건 / −10회 / 변화 없음 */
    public static String delta(long before, long after, String unit) {
        long d = after - before;
        if (d == 0) return "변화 없음";
        return (d > 0 ? "+" : "−") + String.format("%,d", Math.abs(d)) + unit;
    }
}

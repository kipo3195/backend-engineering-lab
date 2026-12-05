import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertAll;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;

public class PolicySnapshotTest {
    private static final long TIMEOUT_SECONDS = 5;

    @Test
    @DisplayName("TC-001: 참조 교체 중에도 기존 요청은 최초 Snapshot으로 정책을 판단한다")
    void shouldKeepInitialSnapshotUntilEvaluationCompletes() throws Exception {
        // Given
        PolicySnapshot v1 = new PolicySnapshot(true, false);
        PolicySnapshot v2 = new PolicySnapshot(false, true);
        PolicyEvaluator evaluator = new PolicyEvaluator(v1);
        // 조회 스레드가 V1의 Global 정책 점검을 마쳐야 갱신을 시작한다.
        CountDownLatch globalChecked = new CountDownLatch(1);
        // V2 참조 교체가 완료되어야 조회 스레드가 Feature 점검을 재개한다.
        CountDownLatch snapshotReplaced = new CountDownLatch(1);
        ExecutorService executor = Executors.newFixedThreadPool(2);

        try {
            // When
            Future<PolicyEvaluator.Evaluation> lookup = executor.submit(() ->
                    evaluator.evaluate(() -> {
                        globalChecked.countDown();
                        await(snapshotReplaced, "Snapshot 참조 교체 완료");
                    }));
            Future<?> update = executor.submit(() -> {
                await(globalChecked, "Global 정책 점검 완료");
                evaluator.replaceSnapshot(v2);
                snapshotReplaced.countDown();
            });

            // Future.get으로 두 작업의 예외를 테스트 스레드에 전달한다.
            update.get(TIMEOUT_SECONDS, TimeUnit.SECONDS);
            PolicyEvaluator.Evaluation evaluation = lookup.get(TIMEOUT_SECONDS, TimeUnit.SECONDS);

            // Then
            assertAll(
                    () -> assertSame(v2, evaluator.currentSnapshot(), "공유 참조는 V2로 교체되어야 한다"),
                    () -> assertSame(v1, evaluation.snapshot(), "기존 요청은 V1 참조를 유지해야 한다"),
                    () -> assertTrue(evaluation.globalEnabled(), "Global은 V1의 ON이어야 한다"),
                    () -> assertFalse(evaluation.featureEnabled(), "교체 이후에도 Feature는 V1의 OFF이어야 한다"),
                    () -> assertEquals(PolicyEvaluator.Decision.DENY, evaluation.decision())
            );
        } finally {
            executor.shutdownNow();
            assertTrue(executor.awaitTermination(TIMEOUT_SECONDS, TimeUnit.SECONDS),
                    "테스트 작업 스레드가 종료되어야 한다");
        }
    }

    private static void await(CountDownLatch latch, String signal) {
        try {
            assertTrue(latch.await(TIMEOUT_SECONDS, TimeUnit.SECONDS), signal + " 대기 시간 초과");
        } catch (InterruptedException exception) {
            Thread.currentThread().interrupt();
            throw new AssertionError(signal + " 대기 중 인터럽트 발생", exception);
        }
    }
}

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertAll;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

public class PolicySnapshotTest {
    private static final long TIMEOUT_SECONDS = 5;

    @Test
    @DisplayName("TC-002: 원본 정책 데이터 변경 이후에도 Snapshot의 정책 상태를 유지한다")
    void shouldNotBeAffectedByOriginalMapChanges() {
        // Given
        // 원본 데이터 정책
        Map<String, Boolean> original = new HashMap<>();
        original.put("message", false);
        PolicySnapshot snapshot = new PolicySnapshot(true, original);

        // When
        // 원본 데이터 정책 변경
        original.put("message", true);

        // Then
        assertTrue(original.get("message")); // 원본 데이터 정책 
        assertTrue(snapshot.globalEnabled()); // Snapshot의 Global 정책은 그대로 유지
        assertFalse(snapshot.featurePolicies().get("message")); // Snapshot의 Feature 정책은 원본 데이터 변경 이후에도 그대로 유지
    }

    @Test
    @DisplayName("TC-002: Snapshot 내부 정책 데이터의 직접 변경을 거부한다")
    void shouldRejectDirectModification() {
        // Given
        // 원본 데이터 정책
        Map<String, Boolean> original = new HashMap<>();
        original.put("message", false);
        PolicySnapshot snapshot = new PolicySnapshot(true, original);

        // When & Then
        // 내부 데이터 직접 변경시 UnsupportedOperationException 발생
        assertThrows(
                UnsupportedOperationException.class,
                () -> snapshot.featurePolicies().put("message", true)
        );

        // Snapshot의 정책 상태는 그대로 유지
        assertTrue(snapshot.globalEnabled());

        // Snapshot의 Feature 정책은 원본 데이터 변경 이후에도 그대로 유지
        assertFalse(snapshot.featurePolicies().get("message"));
    }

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

    @Test
    @DisplayName("TC-003: Snapshot 교체 이후 다른 스레드의 신규 요청은 변경된 Snapshot을 참조한다")
    void shouldUseUpdatedSnapshotForNewRequestAfterReplacement() throws Exception {
        // Given
        PolicySnapshot v1 = new PolicySnapshot(true, false);
        PolicySnapshot v2 = new PolicySnapshot(false, true);
        PolicyEvaluator evaluator = new PolicyEvaluator(v1);
        CountDownLatch initialEvaluationCompleted = new CountDownLatch(1);
        CountDownLatch snapshotReplaced = new CountDownLatch(1);
        ExecutorService executor = Executors.newFixedThreadPool(2);

        try {
            // When
            Future<PolicyEvaluator.Evaluation> lookup = executor.submit(() -> {
                PolicyEvaluator.Evaluation initial = evaluator.evaluate();
                assertAll(
                        () -> assertSame(v1, initial.snapshot(), "최초 요청은 V1을 참조해야 한다"),
                        () -> assertTrue(initial.globalEnabled(), "최초 Global은 V1의 ON이어야 한다"),
                        () -> assertFalse(initial.featureEnabled(), "최초 Feature는 V1의 OFF이어야 한다"),
                        () -> assertEquals(PolicyEvaluator.Decision.DENY, initial.decision())
                );
                // 최초 판단 완료 이후에만 갱신 스레드가 V2로 교체한다.
                initialEvaluationCompleted.countDown();
                await(snapshotReplaced, "Snapshot 참조 교체 완료");
                // 같은 조회 스레드에서 새 요청을 시작하여 Snapshot을 다시 조회한다.
                return evaluator.evaluate();
            });
            Future<?> update = executor.submit(() -> {
                await(initialEvaluationCompleted, "최초 정책 판단 완료");
                evaluator.replaceSnapshot(v2);
                snapshotReplaced.countDown();
            });

            // 두 작업의 예외를 테스트 스레드에 전달한다.
            update.get(TIMEOUT_SECONDS, TimeUnit.SECONDS);
            PolicyEvaluator.Evaluation updated = lookup.get(TIMEOUT_SECONDS, TimeUnit.SECONDS);

            // Then
            assertAll(
                    () -> assertSame(v2, evaluator.currentSnapshot(), "공유 참조는 V2로 교체되어야 한다"),
                    () -> assertSame(v2, updated.snapshot(), "교체 이후 신규 요청은 V2를 참조해야 한다"),
                    () -> assertFalse(updated.globalEnabled(), "신규 Global은 V2의 OFF이어야 한다"),
                    () -> assertTrue(updated.featureEnabled(), "신규 Feature는 V2의 ON이어야 한다"),
                    () -> assertEquals(PolicyEvaluator.Decision.DENY, updated.decision())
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

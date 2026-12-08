import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

class LockPolicyEvaluatorTest {
    @Test
    @DisplayName("Lock 방식도 모든 정책 조합에서 Snapshot 방식과 동일하게 판단한다")
    void shouldEvaluateUpdatedPoliciesLikeSnapshot() {
        LockPolicyEvaluator locked = new LockPolicyEvaluator(false, false);
        for (boolean global : new boolean[]{false, true}) {
            for (boolean feature : new boolean[]{false, true}) {
                locked.update(global, feature);
                PolicyEvaluator snapshot = new PolicyEvaluator(new PolicySnapshot(global, feature));

                PolicyEvaluator.Evaluation actual = locked.evaluate();
                assertEquals(global, actual.globalEnabled());
                assertEquals(feature, actual.featureEnabled());
                assertEquals(snapshot.evaluate(), actual);
            }
        }
    }

    @Test
    @DisplayName("Lock 방식은 동시 조회와 갱신 중 Global과 Feature의 버전 혼재를 방지한다")
    void shouldKeepPolicyPairConsistentDuringUpdates() throws Exception {
        LockPolicyEvaluator evaluator = new LockPolicyEvaluator(true, false);
        CountDownLatch start = new CountDownLatch(1);
        var executor = Executors.newFixedThreadPool(2);
        try {
            var writer = executor.submit(() -> {
                assertTrue(start.await(5, TimeUnit.SECONDS));
                for (int i = 0; i < 10_000; i++) {
                    boolean global = i % 2 == 0;
                    evaluator.update(global, !global);
                }
                return null;
            });
            var reader = executor.submit(() -> {
                assertTrue(start.await(5, TimeUnit.SECONDS));
                for (int i = 0; i < 10_000; i++) {
                    PolicyEvaluator.Evaluation result = evaluator.evaluate();
                    assertEquals(!result.globalEnabled(), result.featureEnabled());
                    assertEquals(PolicyEvaluator.Decision.DENY, result.decision());
                }
                return null;
            });
            start.countDown();
            writer.get(5, TimeUnit.SECONDS);
            reader.get(5, TimeUnit.SECONDS);
        } finally {
            executor.shutdownNow();
            assertTrue(executor.awaitTermination(5, TimeUnit.SECONDS));
        }
    }
}

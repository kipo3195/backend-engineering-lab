import java.util.Objects;
import java.util.concurrent.atomic.AtomicReference;

public final class PolicyEvaluator {
    private final AtomicReference<PolicySnapshot> currentSnapshot;

    public PolicyEvaluator(PolicySnapshot initialSnapshot) {
        currentSnapshot = new AtomicReference<>(Objects.requireNonNull(initialSnapshot));
    }

    public PolicySnapshot currentSnapshot() {
        return currentSnapshot.get();
    }

    public void replaceSnapshot(PolicySnapshot snapshot) {
        currentSnapshot.set(Objects.requireNonNull(snapshot));
    }

    public Evaluation evaluate() {
        return evaluate(() -> { });
    }

    // 테스트에서 Global 점검과 Feature 점검 사이의 실행 순서를 제어하는 지점.
    Evaluation evaluate(Runnable afterGlobalCheck) {
        return evaluateSnapshot(currentSnapshot.get(), afterGlobalCheck);
    }

    static Evaluation evaluateSnapshot(PolicySnapshot snapshot) {
        return evaluateSnapshot(snapshot, () -> { });
    }

    private static Evaluation evaluateSnapshot(PolicySnapshot snapshot, Runnable afterGlobalCheck) {
        boolean globalEnabled = snapshot.globalEnabled();
        afterGlobalCheck.run();
        boolean featureEnabled = snapshot.featureEnabled();
        Decision decision = globalEnabled && featureEnabled ? Decision.ALLOW : Decision.DENY;
        return new Evaluation(snapshot, globalEnabled, featureEnabled, decision);
    }

    public enum Decision {
        ALLOW, DENY
    }

    public record Evaluation(PolicySnapshot snapshot, boolean globalEnabled,
                             boolean featureEnabled, Decision decision) {
    }
}

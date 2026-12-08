import java.util.Objects;
import java.util.concurrent.locks.Lock;
import java.util.concurrent.locks.ReentrantReadWriteLock;

/** 측정 비교군: 동일한 불변 Snapshot의 조회·교체를 Read/Write Lock으로 보호한다. */
final class LockPolicyEvaluator {
    private final ReentrantReadWriteLock lock = new ReentrantReadWriteLock();
    private final Lock readLock = lock.readLock();
    private final Lock writeLock = lock.writeLock();
    private PolicySnapshot currentSnapshot;

    LockPolicyEvaluator(boolean globalEnabled, boolean featureEnabled) {
        this(new PolicySnapshot(globalEnabled, featureEnabled));
    }

    LockPolicyEvaluator(PolicySnapshot initialSnapshot) {
        currentSnapshot = Objects.requireNonNull(initialSnapshot);
    }

    PolicyEvaluator.Evaluation evaluate() {
        readLock.lock();
        try {
            return PolicyEvaluator.evaluateSnapshot(currentSnapshot);
        } finally {
            readLock.unlock();
        }
    }

    void update(boolean globalEnabled, boolean featureEnabled) {
        replaceSnapshot(new PolicySnapshot(globalEnabled, featureEnabled));
    }

    void replaceSnapshot(PolicySnapshot snapshot) {
        Objects.requireNonNull(snapshot);
        writeLock.lock();
        try {
            currentSnapshot = snapshot;
        } finally {
            writeLock.unlock();
        }
    }
}

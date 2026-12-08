import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

import java.util.Arrays;
import java.util.Locale;
import java.util.concurrent.TimeUnit;
import java.util.function.Supplier;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * MS-001: 조회 스레드 1개, 갱신 스레드 없음.
 * 실행: gradle measurement --tests Measurement001Test (immutable-snapshot 디렉터리에서 실행)
 *
 * Lock 경로는 하나의 ReentrantReadWriteLock으로 불변 Snapshot 참조를 보호한다.
 * 조회는 Read Lock을, 갱신은 Write Lock을 사용한다 (기본 비공정 모드).
 * Snapshot 경로는 불변 정책을 AtomicReference로 조회한다.
 * 두 경로 모두 같은 PolicySnapshot과 정책 판단 메서드 및 반환 타입을 사용한다.
 * 참조 공유 방식과 JVM 최적화도 다르므로 차이 전체를 순수한 Lock 비용으로 해석하지 않는다.
 * 간이 측정이므로 JVM 최적화, GC, OS 스케줄링에 영향을 받는다.
 * P99는 별도의 개별 호출 측정이며 nanoTime()의 비용도 포함한다.
 * 처리량의 역수와 P99를 동일한 모집단의 통계로 해석하지 않는다.
 */
@Tag("measurement")
public class Measurement001Test {
    private static final long WARMUP_NANOS = TimeUnit.SECONDS.toNanos(1);
    private static final long MEASUREMENT_NANOS = TimeUnit.SECONDS.toNanos(1);
    private static final int ROUNDS = 3;
    private static final int BATCH_SIZE = 1_024;
    private static final int LATENCY_SAMPLES = 100_000;

    // 결과를 외부에 노출하여 사용하지 않는 조회가 제거되는 것을 방지한다.
    private static volatile long consumedDecisions;

    @Test
    @DisplayName("MS-001: 단일 조회, 갱신 없음 상황에서 Lock 비용을 측정한다")
    void measureUncontendedLockOverhead() {
        PolicySnapshot snapshot = new PolicySnapshot(true, true);
        PolicyEvaluator evaluator = new PolicyEvaluator(snapshot);
        LockPolicyEvaluator lockEvaluator = new LockPolicyEvaluator(snapshot);
        Supplier<PolicyEvaluator.Decision> immutableSnapshot = () -> evaluator.evaluate().decision();
        Supplier<PolicyEvaluator.Decision> locked = () -> lockEvaluator.evaluate().decision();

        // 두 경로가 동일한 정책과 판단 결과를 사용하는지 측정 전에 확인한다.
        assertEquals(immutableSnapshot.get(), locked.get());
        assertEquals(PolicyEvaluator.Decision.ALLOW, immutableSnapshot.get());

        measureThroughput(immutableSnapshot, WARMUP_NANOS);
        measureThroughput(locked, WARMUP_NANOS);
        measureLatencies(immutableSnapshot);
        measureLatencies(locked);

        System.out.println("MS-001: readers=1, writers=0, warmup=1s/strategy, rounds=3");
        System.out.println("Lock strategy: ReentrantReadWriteLock (non-fair), read lock per lookup");
        System.out.println("P99: separate 100000-call sample per strategy/round; includes timer overhead");
        System.out.println("round,strategy,throughput_ops_per_second,p99_latency_us");
        for (int round = 1; round <= ROUNDS; round++) {
            // 실행 순서에 따른 편향을 줄이기 위해 라운드마다 순서를 교대한다.
            if (round % 2 == 1) {
                measureAndPrint(round, "immutable-snapshot", immutableSnapshot);
                measureAndPrint(round, "read-write-lock", locked);
            } else {
                measureAndPrint(round, "read-write-lock", locked);
                measureAndPrint(round, "immutable-snapshot", immutableSnapshot);
            }
        }
        // 환경에 따라 성능 순위가 바뀔 수 있으므로 상대 성능을 assertion으로 검사하지 않는다.
        assertEquals(snapshot, evaluator.currentSnapshot());
    }

    private static void measureAndPrint(int round, String strategy,
                                       Supplier<PolicyEvaluator.Decision> lookup) {
        double throughput = measureThroughput(lookup, MEASUREMENT_NANOS);
        long[] latencies = measureLatencies(lookup);
        Arrays.sort(latencies);
        int p99Index = (int) Math.ceil(latencies.length * 0.99) - 1;
        double p99Micros = latencies[p99Index] / 1_000.0;

        assertTrue(Double.isFinite(throughput) && throughput > 0);
        assertTrue(p99Micros >= 0);
        System.out.printf(Locale.ROOT, "%d,%s,%.2f,%.3f%n",
                round, strategy, throughput, p99Micros);
    }

    private static double measureThroughput(Supplier<PolicyEvaluator.Decision> lookup,
                                            long durationNanos) {
        long operations = 0;
        long allowed = 0;
        long started = System.nanoTime();
        long elapsed;
        do {
            // 시간 확인 비용을 매 조회마다 지불하지 않도록 배치 단위로 반복한다.
            for (int i = 0; i < BATCH_SIZE; i++) {
                if (lookup.get() == PolicyEvaluator.Decision.ALLOW) {
                    allowed++;
                }
            }
            operations += BATCH_SIZE;
            elapsed = System.nanoTime() - started;
        } while (elapsed < durationNanos);
        consumedDecisions = allowed;
        return operations * 1_000_000_000.0 / elapsed;
    }

    private static long[] measureLatencies(Supplier<PolicyEvaluator.Decision> lookup) {
        long[] latencies = new long[LATENCY_SAMPLES];
        long allowed = 0;
        for (int i = 0; i < latencies.length; i++) {
            long started = System.nanoTime();
            PolicyEvaluator.Decision decision = lookup.get();
            latencies[i] = System.nanoTime() - started;
            if (decision == PolicyEvaluator.Decision.ALLOW) {
                allowed++;
            }
        }
        consumedDecisions = allowed;
        return latencies;
    }
}

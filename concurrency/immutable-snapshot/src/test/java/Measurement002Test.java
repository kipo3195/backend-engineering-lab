import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Locale;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.LongFunction;
import java.util.function.Supplier;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * MS-002: 조회 스레드 1·2·4·8개, 갱신 없음. 실행: gradle measurement --tests Measurement002Test
 * 두 경로는 같은 불변 정책과 판단 메서드를 사용하며, 참조 공유 방식을 비교한다.
 * 처리량과 P99는 별도 단계에서 측정하며, P99에는 nanoTime() 비용이 포함된다.
 * 반복 조회의 JVM 최적화 영향을 배제할 수 없으며 실제 서비스의 개선 배율을 의미하지 않는다.
 */
@Tag("measurement")
public class Measurement002Test {
    private static final int[] READER_COUNTS = {1, 2, 4, 8};
    private static final int ROUNDS = 3;
    private static final int BATCH_SIZE = 1_024;
    private static final int LATENCY_SAMPLES_PER_READER = 100_000;
    private static final long DURATION_NANOS = TimeUnit.SECONDS.toNanos(1);
    private static final long TIMEOUT_SECONDS = 30;

    @Test
    @DisplayName("MS-002: 조회 스레드 1·2·4·8개에서 조회 확장성을 비교한다")
    void measureConcurrentReadsWithoutUpdates() throws Exception {
        PolicySnapshot initial = new PolicySnapshot(true, true);
        PolicyEvaluator snapshotEvaluator = new PolicyEvaluator(initial);
        LockPolicyEvaluator lockEvaluator = new LockPolicyEvaluator(initial);
        Supplier<PolicyEvaluator.Decision> snapshot = () -> snapshotEvaluator.evaluate().decision();
        Supplier<PolicyEvaluator.Decision> locked = () -> lockEvaluator.evaluate().decision();
        assertEquals(PolicyEvaluator.Decision.ALLOW, snapshot.get());
        assertEquals(snapshot.get(), locked.get());

        System.out.println("MS-002: readers=1/2/4/8, writers=0, warmup=1s/strategy/count, rounds=3");
        System.out.println("Both strategies: same immutable PolicySnapshot and evaluation method; AtomicReference vs plain reference under non-fair Read/Write Lock");
        System.out.println("Throughput: total across readers; P99: pooled 100000-call sample/reader, timer overhead included");
        System.out.println("readers,round,strategy,throughput_ops_per_second,p99_latency_us");
        for (int readers : READER_COUNTS) {
            ExecutorService executor = Executors.newFixedThreadPool(readers);
            try {
                // 실제 측정과 같은 동시 조회 조건으로 두 측정 경로를 워밍업한다.
                measureThroughput(executor, readers, snapshot);
                measureThroughput(executor, readers, locked);
                measureP99(executor, readers, snapshot);
                measureP99(executor, readers, locked);

                for (int round = 1; round <= ROUNDS; round++) {
                    if (round % 2 == 1) {
                        measureAndPrint(executor, readers, round, "immutable-snapshot", snapshot);
                        measureAndPrint(executor, readers, round, "read-write-lock", locked);
                    } else {
                        measureAndPrint(executor, readers, round, "read-write-lock", locked);
                        measureAndPrint(executor, readers, round, "immutable-snapshot", snapshot);
                    }
                }
                assertEquals(initial, snapshotEvaluator.currentSnapshot());
                assertEquals(PolicyEvaluator.Decision.ALLOW, locked.get());
                // 성능 순위는 환경에 따라 달라지므로 상대 성능은 assertion으로 검사하지 않는다.
            } finally {
                executor.shutdownNow();
                assertTrue(executor.awaitTermination(TIMEOUT_SECONDS, TimeUnit.SECONDS),
                        "조회 스레드가 종료되어야 한다");
            }
        }
    }

    private static void measureAndPrint(ExecutorService executor, int readers, int round, String strategy,
                                        Supplier<PolicyEvaluator.Decision> lookup) throws Exception {
        double throughput = measureThroughput(executor, readers, lookup);
        double p99Micros = measureP99(executor, readers, lookup);
        assertTrue(Double.isFinite(throughput) && throughput > 0);
        assertTrue(p99Micros >= 0);
        System.out.printf(Locale.ROOT, "%d,%d,%s,%.2f,%.3f%n",
                readers, round, strategy, throughput, p99Micros);
    }

    private static double measureThroughput(ExecutorService executor, int readers,
                                            Supplier<PolicyEvaluator.Decision> lookup) throws Exception {
        Phase phase = runReaders(executor, readers, started -> {
            long operations = 0;
            long allowed = 0;
            long finished;
            do {
                checkInterrupted();
                for (int i = 0; i < BATCH_SIZE; i++) {
                    if (lookup.get() == PolicyEvaluator.Decision.ALLOW) {
                        allowed++;
                    }
                }
                operations += BATCH_SIZE;
                finished = System.nanoTime();
            } while (finished - started < DURATION_NANOS);
            return new ReaderResult(operations, allowed, finished, new long[0]);
        });
        long totalOperations = 0;
        long elapsed = 0;
        for (ReaderResult result : phase.results()) {
            // 결과를 사용하여 사용하지 않는 조회가 최적화로 제거되는 것을 줄인다.
            assertEquals(result.operations(), result.allowed());
            assertTrue(result.operations() > 0, "모든 조회 스레드가 실행되어야 한다");
            totalOperations += result.operations();
            elapsed = Math.max(elapsed, result.finished() - phase.started());
        }
        // 스레드 생성과 결과 회수 시간을 제외하고, 공통 시작부터 마지막 조회 완료까지로 계산한다.
        return totalOperations * 1_000_000_000.0 / elapsed;
    }

    private static double measureP99(ExecutorService executor, int readers,
                                     Supplier<PolicyEvaluator.Decision> lookup) throws Exception {
        CountDownLatch sampled = new CountDownLatch(readers);
        Phase phase = runReaders(executor, readers, ignored -> {
            long[] samples = new long[LATENCY_SAMPLES_PER_READER];
            long allowed = 0;
            for (int i = 0; i < samples.length; i++) {
                if (i % BATCH_SIZE == 0) {
                    checkInterrupted();
                }
                long started = System.nanoTime();
                PolicyEvaluator.Decision decision = lookup.get();
                samples[i] = System.nanoTime() - started;
                if (decision == PolicyEvaluator.Decision.ALLOW) {
                    allowed++;
                }
            }
            long operations = samples.length;
            sampled.countDown();
            // 먼저 표본 수집을 마친 스레드도 나머지 수집이 끝날 때까지 조회 부하를 유지한다.
            while (sampled.getCount() > 0) {
                checkInterrupted();
                for (int i = 0; i < BATCH_SIZE; i++) {
                    if (lookup.get() == PolicyEvaluator.Decision.ALLOW) {
                        allowed++;
                    }
                }
                operations += BATCH_SIZE;
            }
            return new ReaderResult(operations, allowed, System.nanoTime(), samples);
        });

        long[] pooled = new long[readers * LATENCY_SAMPLES_PER_READER];
        int offset = 0;
        for (ReaderResult result : phase.results()) {
            assertEquals(result.operations(), result.allowed());
            System.arraycopy(result.samples(), 0, pooled, offset, result.samples().length);
            offset += result.samples().length;
        }
        Arrays.sort(pooled);
        return pooled[(int) Math.ceil(pooled.length * 0.99) - 1] / 1_000.0;
    }

    private static Phase runReaders(ExecutorService executor, int readers,
                                    LongFunction<ReaderResult> work) throws Exception {
        CountDownLatch ready = new CountDownLatch(readers);
        CountDownLatch start = new CountDownLatch(1);
        AtomicLong started = new AtomicLong();
        List<Future<ReaderResult>> futures = new ArrayList<>();
        try {
            for (int i = 0; i < readers; i++) {
                futures.add(executor.submit(() -> {
                    ready.countDown();
                    assertTrue(start.await(TIMEOUT_SECONDS, TimeUnit.SECONDS), "조회 시작 대기 시간 초과");
                    return work.apply(started.get());
                }));
            }
            assertTrue(ready.await(TIMEOUT_SECONDS, TimeUnit.SECONDS), "조회 스레드 준비 시간 초과");
            started.set(System.nanoTime());
            start.countDown();
            List<ReaderResult> results = new ArrayList<>();
            for (Future<ReaderResult> future : futures) {
                results.add(future.get(TIMEOUT_SECONDS, TimeUnit.SECONDS));
            }
            return new Phase(started.get(), results);
        } finally {
            for (Future<ReaderResult> future : futures) {
                future.cancel(true);
            }
        }
    }

    private static void checkInterrupted() {
        if (Thread.currentThread().isInterrupted()) {
            throw new AssertionError("조회 측정 작업이 중단되었다");
        }
    }

    private record ReaderResult(long operations, long allowed, long finished, long[] samples) {
    }

    private record Phase(long started, List<ReaderResult> results) {
    }
}

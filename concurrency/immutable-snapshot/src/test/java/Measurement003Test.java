import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Locale;
import java.util.SplittableRandom;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Consumer;
import java.util.function.Supplier;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * MS-003: 조회 8개, 갱신 1개, 갱신 주기 100ms. 실행: gradle measurement --tests Measurement003Test
 * 갱신 ON/OFF 모두 같은 스레드 구성과 측정 절차를 사용한다.
 * OFF에서는 갱신 스레드가 같은 주기로 깨어나지만 정책을 변경하지 않는다.
 * 처리량과 지연을 별도 단계로 측정한다. 지연 표본은 전체 측정 구간에 걸쳐 수집한다.
 * P99에는 타이머 호출 비용이 포함되며, 드문 갱신 대기를 모두 포착하는 지표는 아니다.
 * 참조 공유 방식과 JVM 최적화도 다르므로 차이 전체를 Lock 비용으로 해석하지 않는다.
 */
@Tag("measurement")
public class Measurement003Test {
    private static final int READERS = 8;
    private static final int ROUNDS = 3;
    private static final int BATCH_SIZE = 1_024;
    private static final int LATENCY_SAMPLE_INTERVAL = 64;
    private static final int MAX_SAMPLES_PER_READER = 100_000;
    private static final long UPDATE_INTERVAL_NANOS = TimeUnit.MILLISECONDS.toNanos(100);
    private static final long WARMUP_NANOS = TimeUnit.SECONDS.toNanos(1);
    private static final long MEASUREMENT_NANOS = TimeUnit.SECONDS.toNanos(2);
    private static final long TIMEOUT_SECONDS = 30;

    @Test
    @DisplayName("MS-003: 조회 스레드 8개에서 주기적 갱신 ON/OFF의 영향을 비교한다")
    void measureConcurrentReadsWithPeriodicUpdates() throws Exception {
        PolicySnapshot initial = new PolicySnapshot(true, false);
        PolicyEvaluator snapshotEvaluator = new PolicyEvaluator(initial);
        LockPolicyEvaluator lockEvaluator = new LockPolicyEvaluator(initial);
        Strategy snapshot = new Strategy("immutable-snapshot",
                () -> snapshotEvaluator.evaluate().decision(),
                global -> snapshotEvaluator.replaceSnapshot(new PolicySnapshot(global, !global)));
        Strategy locked = new Strategy("read-write-lock",
                () -> lockEvaluator.evaluate().decision(),
                global -> lockEvaluator.replaceSnapshot(new PolicySnapshot(global, !global)));

        ExecutorService executor = Executors.newFixedThreadPool(READERS + 1);
        try {
            // 모든 비교 조건에서 처리량과 지연 경로를 각각 워밍업한다.
            for (Strategy strategy : List.of(snapshot, locked)) {
                for (UpdateMode mode : UpdateMode.values()) {
                    runPhase(executor, strategy, WARMUP_NANOS, false, mode);
                    runPhase(executor, strategy, WARMUP_NANOS, true, mode);
                }
            }

            System.out.println("MS-003: readers=8, writers=1, update_interval=100ms, duration=2s/phase, rounds=3");
            System.out.println("Lock strategy: ReentrantReadWriteLock (non-fair), read/write locks on immutable snapshot reference; same snapshot structure and evaluation method");
            System.out.println("Updates: alternate (global=true,feature=false) and (global=false,feature=true), always DENY");
            System.out.println("Update OFF: same writer wake-up interval, no policy mutation");
            System.out.println("P99: separate phase, sample every 64 reads, reservoir up to 100000 samples/reader, timer overhead included");
            System.out.println("round,strategy,updates,throughput_ops_per_second,p99_latency_us,throughput_updates,latency_updates,latency_samples");
            List<Comparison> comparisons = new ArrayList<>();
            for (int round = 1; round <= ROUNDS; round++) {
                if (round % 2 == 1) {
                    comparisons.add(compareUpdateModes(executor, round, snapshot));
                    comparisons.add(compareUpdateModes(executor, round, locked));
                } else {
                    comparisons.add(compareUpdateModes(executor, round, locked));
                    comparisons.add(compareUpdateModes(executor, round, snapshot));
                }
            }
            System.out.println("Summary: throughput change = (ON / OFF - 1) * 100; P99 columns are medians of round P99s");
            System.out.println("strategy,off_mean_ops_per_second,on_mean_ops_per_second,throughput_change_percent,off_median_round_p99_us,on_median_round_p99_us");
            printSummary(snapshot.name(), comparisons);
            printSummary(locked.name(), comparisons);
            // 상대 성능은 실행 환경에 따라 달라지므로 우열을 assertion으로 검사하지 않는다.
        } finally {
            executor.shutdownNow();
            assertTrue(executor.awaitTermination(TIMEOUT_SECONDS, TimeUnit.SECONDS),
                    "조회 및 갱신 스레드가 종료되어야 한다");
        }
    }

    private static Comparison compareUpdateModes(ExecutorService executor, int round,
                                                 Strategy strategy) throws Exception {
        Measurement off;
        Measurement on;
        // 구현의 실행 순서뿐 아니라 갱신 ON/OFF 순서도 라운드마다 교대한다.
        if (round % 2 == 1) {
            off = measureAndPrint(executor, round, strategy, UpdateMode.OFF);
            on = measureAndPrint(executor, round, strategy, UpdateMode.ON);
        } else {
            on = measureAndPrint(executor, round, strategy, UpdateMode.ON);
            off = measureAndPrint(executor, round, strategy, UpdateMode.OFF);
        }
        return new Comparison(strategy.name(), off, on);
    }

    private static Measurement measureAndPrint(ExecutorService executor, int round,
                                                Strategy strategy, UpdateMode mode) throws Exception {
        Phase throughput = runPhase(executor, strategy, MEASUREMENT_NANOS, false, mode);
        Phase latency = runPhase(executor, strategy, MEASUREMENT_NANOS, true, mode);
        assertTrue(Double.isFinite(throughput.throughput()) && throughput.throughput() > 0);
        assertTrue(latency.p99Micros() >= 0);
        System.out.printf(Locale.ROOT, "%d,%s,%s,%.2f,%.3f,%d,%d,%d%n",
                round, strategy.name(), mode, throughput.throughput(), latency.p99Micros(),
                throughput.updates(), latency.updates(), latency.sampleCount());
        return new Measurement(throughput.throughput(), latency.p99Micros());
    }

    private static void printSummary(String strategy, List<Comparison> comparisons) {
        List<Comparison> selected = comparisons.stream()
                .filter(comparison -> comparison.strategy().equals(strategy)).toList();
        double off = selected.stream().mapToDouble(c -> c.off().throughput()).average().orElseThrow();
        double on = selected.stream().mapToDouble(c -> c.on().throughput()).average().orElseThrow();
        double[] offP99s = selected.stream().mapToDouble(c -> c.off().p99Micros()).sorted().toArray();
        double[] onP99s = selected.stream().mapToDouble(c -> c.on().p99Micros()).sorted().toArray();
        System.out.printf(Locale.ROOT, "%s,%.2f,%.2f,%+.2f,%.3f,%.3f%n",
                strategy, off, on, (on / off - 1) * 100,
                offP99s[offP99s.length / 2], onP99s[onP99s.length / 2]);
    }

    private static Phase runPhase(ExecutorService executor, Strategy strategy,
                                   long durationNanos, boolean sampleLatency, UpdateMode mode) throws Exception {
        // 매 단계의 초기 상태를 통일한다. 측정 중 갱신은 전용 스레드만 수행한다.
        strategy.update().accept(true);
        CountDownLatch ready = new CountDownLatch(READERS + 1);
        CountDownLatch start = new CountDownLatch(1);
        CountDownLatch readersDone = new CountDownLatch(READERS);
        AtomicLong started = new AtomicLong();
        List<Future<ReaderResult>> readers = new ArrayList<>();
        List<Future<?>> tasks = new ArrayList<>();
        try {
            for (int i = 0; i < READERS; i++) {
                Future<ReaderResult> reader = executor.submit(() -> {
                    // 메모리 할당과 난수 초기화는 시작 신호 전에 수행한다.
                    long[] samples = new long[sampleLatency ? MAX_SAMPLES_PER_READER : 0];
                    SplittableRandom random = new SplittableRandom();
                    ready.countDown();
                    try {
                        awaitStart(start);
                        return read(strategy.lookup(), started.get(), durationNanos, samples, random);
                    } finally {
                        readersDone.countDown();
                    }
                });
                readers.add(reader);
                tasks.add(reader);
            }
            Future<Long> writer = executor.submit(() -> {
                ready.countDown();
                awaitStart(start);
                long nextUpdate = started.get() + UPDATE_INTERVAL_NANOS;
                long updates = 0;
                boolean global = false;
                while (readersDone.getCount() > 0) {
                    long remaining = nextUpdate - System.nanoTime();
                    if (readersDone.await(Math.max(0, remaining), TimeUnit.NANOSECONDS)) {
                        break;
                    }
                    if (mode == UpdateMode.ON) {
                        strategy.update().accept(global);
                        global = !global;
                        updates++;
                    }
                    // 완료 후 100ms 대기한다. 지연된 갱신을 몰아서 실행하지 않는다.
                    nextUpdate = System.nanoTime() + UPDATE_INTERVAL_NANOS;
                }
                return updates;
            });
            tasks.add(writer);
            assertTrue(ready.await(TIMEOUT_SECONDS, TimeUnit.SECONDS), "측정 스레드 준비 시간 초과");
            started.set(System.nanoTime());
            start.countDown();

            long operations = 0;
            long elapsed = 0;
            List<long[]> sampleGroups = new ArrayList<>();
            int sampleCount = 0;
            for (Future<ReaderResult> future : readers) {
                ReaderResult result = future.get(TIMEOUT_SECONDS, TimeUnit.SECONDS);
                assertTrue(result.operations() > 0, "모든 조회 스레드가 실행되어야 한다");
                // 두 정책 버전 모두 DENY이다. ALLOW가 나오면 상태 혼재 또는 구현 오류다.
                assertEquals(result.operations(), result.denied(), "모든 조회는 DENY여야 한다");
                operations += result.operations();
                elapsed = Math.max(elapsed, result.finished() - started.get());
                sampleGroups.add(result.samples());
                sampleCount += result.samples().length;
            }
            long updates = writer.get(TIMEOUT_SECONDS, TimeUnit.SECONDS);
            if (mode == UpdateMode.ON) {
                assertTrue(updates > 0, "ON 모드에서는 측정 중 실제 정책 갱신이 수행되어야 한다");
            } else {
                assertEquals(0L, updates, "OFF 모드에서는 측정 중 정책 갱신이 없어야 한다");
            }
            double p99Micros = Double.NaN;
            if (sampleLatency) {
                long[] pooled = new long[sampleCount];
                int offset = 0;
                for (long[] samples : sampleGroups) {
                    System.arraycopy(samples, 0, pooled, offset, samples.length);
                    offset += samples.length;
                }
                assertTrue(sampleCount > 0);
                Arrays.sort(pooled);
                p99Micros = pooled[(int) Math.ceil(pooled.length * 0.99) - 1] / 1_000.0;
            }
            return new Phase(operations * 1_000_000_000.0 / elapsed, p99Micros, updates, sampleCount);
        } finally {
            for (Future<?> task : tasks) {
                task.cancel(true);
            }
        }
    }

    private static ReaderResult read(Supplier<PolicyEvaluator.Decision> lookup, long started,
                                      long durationNanos, long[] samples, SplittableRandom random) {
        long operations = 0;
        long denied = 0;
        long samplesSeen = 0;
        long finished;
        int batchSize = samples.length > 0 ? LATENCY_SAMPLE_INTERVAL : BATCH_SIZE;
        do {
            if (Thread.currentThread().isInterrupted()) {
                throw new AssertionError("조회 측정 작업이 중단되었다");
            }
            int completed = 0;
            if (samples.length > 0) {
                long before = System.nanoTime();
                PolicyEvaluator.Decision decision = lookup.get();
                long latency = System.nanoTime() - before;
                if (decision == PolicyEvaluator.Decision.DENY) {
                    denied++;
                }
                completed = 1;
                samplesSeen++;
                // 표본이 가득 차면 reservoir sampling으로 전체 구간을 계속 반영한다.
                long slot = samplesSeen <= samples.length ? samplesSeen - 1 : random.nextLong(samplesSeen);
                if (slot < samples.length) {
                    samples[(int) slot] = latency;
                }
            }
            for (int i = completed; i < batchSize; i++) {
                if (lookup.get() == PolicyEvaluator.Decision.DENY) {
                    denied++;
                }
            }
            operations += batchSize;
            finished = System.nanoTime();
        } while (finished - started < durationNanos);
        return new ReaderResult(operations, denied, finished,
                Arrays.copyOf(samples, (int) Math.min(samplesSeen, samples.length)));
    }

    private static void awaitStart(CountDownLatch start) throws InterruptedException {
        assertTrue(start.await(TIMEOUT_SECONDS, TimeUnit.SECONDS), "측정 시작 대기 시간 초과");
    }

    private record Strategy(String name, Supplier<PolicyEvaluator.Decision> lookup,
                            Consumer<Boolean> update) {
    }

    private record ReaderResult(long operations, long denied, long finished, long[] samples) {
    }

    private record Phase(double throughput, double p99Micros, long updates, int sampleCount) {
    }

    private enum UpdateMode {
        OFF, ON
    }

    private record Measurement(double throughput, double p99Micros) {
    }

    private record Comparison(String strategy, Measurement off, Measurement on) {
    }
}

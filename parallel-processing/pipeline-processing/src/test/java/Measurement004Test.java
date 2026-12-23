import com.sun.management.OperatingSystemMXBean;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.lang.management.ManagementFactory;
import java.util.Arrays;
import java.util.List;
import java.util.Locale;
import java.util.concurrent.*;
import java.util.concurrent.atomic.LongAdder;
import java.util.stream.IntStream;

import static org.junit.jupiter.api.Assertions.*;

@Tag("measurement")
public class Measurement004Test {
    private static final OperatingSystemMXBean OS =
            (OperatingSystemMXBean) ManagementFactory.getOperatingSystemMXBean();
    private record Scenario(String name, int firstMillis, int secondMillis) {}
    private record Intermediate(int id, byte[] payload) {}

    @Test
    @Timeout(value = 6, unit = TimeUnit.MINUTES)
    void compareQueueCapacity() throws Exception {
        System.out.printf("ENV os=%s %s arch=%s java=%s vendor=%s processors=%d%n",
                System.getProperty("os.name"), System.getProperty("os.version"),
                System.getProperty("os.arch"), System.getProperty("java.version"),
                System.getProperty("java.vendor"), OS.getAvailableProcessors());
        List<Scenario> scenarios = List.of(new Scenario("SecondSlow", 100, 200),
                new Scenario("FirstSlow", 200, 100));
        for (Scenario scenario : scenarios) {
            run(scenario, true, 4, 0);
            run(scenario, false, 4, 0);
        }
        System.out.println("Round,Scenario,Queue,Makespan(ms),Throughput(ops/s),First(ms/op),Second(ms/op),Put(ms/op),Take(ms/op),Mean queue,Max queue,Max queued payload(KiB),Initial heap(MiB),Peak heap(MiB),CPU(% of one core)");
        for (int round = 1; round <= 3; round++) {
            for (Scenario scenario : scenarios) {
                for (boolean bounded : round % 2 == 1 ? new boolean[]{true, false} : new boolean[]{false, true}) {
                    run(scenario, bounded, 100, round);
                }
            }
        }
    }

    @Test
    @Timeout(value = 5, unit = TimeUnit.MINUTES)
    void observeLargeBoundedQueue() throws Exception {
        observeLargeQueue(true);
    }

    @Test
    @Timeout(value = 5, unit = TimeUnit.MINUTES)
    void observeLargeUnboundedQueue() throws Exception {
        observeLargeQueue(false);
    }

    private static void observeLargeQueue(boolean bounded) throws Exception {
        System.out.printf("ENV os=%s %s arch=%s java=%s vendor=%s processors=%d%n",
                System.getProperty("os.name"), System.getProperty("os.version"),
                System.getProperty("os.arch"), System.getProperty("java.version"),
                System.getProperty("java.vendor"), OS.getAvailableProcessors());
        Scenario scenario = new Scenario("SecondSlow", 100, 200);
        run(scenario, bounded, 40, 0, 10, 10);
        System.out.printf("CONFIG firstWorkers=10 secondWorkers=10 count=10000 payloadBytes=1024 queueCapacity=%d%n",
                bounded ? 10 : Integer.MAX_VALUE);
        System.out.println("Round,Scenario,Queue,Makespan(ms),Throughput(ops/s),First(ms/op),Second(ms/op),Put(ms/op),Take(ms/op),Mean queue,Max queue,Max queued payload(KiB),Initial heap(MiB),Peak heap(MiB),CPU(% of one core)");
        run(scenario, bounded, 10_000, 1, 10, 10);
    }

    private static void run(Scenario scenario, boolean bounded, int count, int round) throws Exception {
        run(scenario, bounded, count, round, 1, 1);
    }

    private static void run(Scenario scenario, boolean bounded, int count, int round,
                            int workersPerStage, int queueCapacity) throws Exception {
        List<Integer> requests = IntStream.range(0, count).boxed().toList();
        long[] firstStart = new long[count], firstEnd = new long[count];
        long[] secondStart = new long[count], secondEnd = new long[count];
        ObservedQueue<Intermediate> queue = new ObservedQueue<>(bounded ? queueCapacity : Integer.MAX_VALUE);
        PipelineProcessor processor = new PipelineProcessor(workersPerStage, workersPerStage, queueCapacity) {
            @Override
            @SuppressWarnings("unchecked")
            <T> BlockingQueue<T> createQueue(int capacity) {
                return (BlockingQueue<T>) queue;
            }
        };
        ScheduledExecutorService sampler = Executors.newSingleThreadScheduledExecutor();
        sampler.submit(() -> {}).get();
        long initialHeap = heap();
        long[] samples = {0, 0, 0, initialHeap}; // count, queue sum, queue max, heap max
        Runnable sample = () -> {
            int size = queue.size();
            samples[0]++;
            samples[1] += size;
            samples[2] = Math.max(samples[2], size);
            samples[3] = Math.max(samples[3], heap());
        };
        long cpuStart = OS.getProcessCpuTime();
        long start = System.nanoTime();
        ScheduledFuture<?> sampling = sampler.scheduleAtFixedRate(sample, 0, 5, TimeUnit.MILLISECONDS);
        List<Integer> results;
        long end, cpuEnd;
        try {
            results = processor.process(requests, id -> {
                firstStart[id] = System.nanoTime();
                pause(scenario.firstMillis);
                byte[] payload = new byte[1024];
                payload[0] = (byte) (int) id;
                Intermediate intermediate = new Intermediate(id, payload);
                firstEnd[id] = System.nanoTime();
                return intermediate;
            }, intermediate -> {
                int id = intermediate.id;
                secondStart[id] = System.nanoTime();
                pause(scenario.secondMillis);
                // 배열을 후행 단계까지 전달하고 최종 결과에는 보관하지 않는다.
                assertEquals(1024, intermediate.payload.length);
                assertEquals((byte) id, intermediate.payload[0]);
                secondEnd[id] = System.nanoTime();
                return id;
            });
            end = System.nanoTime();
            cpuEnd = OS.getProcessCpuTime();
        } finally {
            sampling.cancel(false);
            sampler.shutdown();
            assertTrue(sampler.awaitTermination(5, TimeUnit.SECONDS));
        }
        assertEquals(requests, results.stream().sorted().toList(), "ID 누락·중복 확인");
        assertEquals(count, queue.putCount.sum());
        assertEquals(count, queue.takeCount.sum());
        assertTrue(queue.isEmpty());
        assertTrue(samples[0] > 0);
        assertTrue(samples[2] <= (bounded ? queueCapacity : count));
        for (int id : requests) {
            assertTrue(firstStart[id] >= start);
            assertTrue(firstEnd[id] >= firstStart[id]);
            assertTrue(secondStart[id] >= firstEnd[id]);
            assertTrue(secondEnd[id] >= secondStart[id] && secondEnd[id] <= end);
        }
        verifyConcurrency(firstStart, firstEnd, workersPerStage);
        verifyConcurrency(secondStart, secondEnd, workersPerStage);
        if (round == 0) return;
        double elapsed = end - start;
        System.out.printf(Locale.ROOT,
                "%d,%s,%s,%.3f,%.3f,%.3f,%.3f,%.3f,%.3f,%.3f,%d,%.3f,%.3f,%.3f,%.3f%n",
                round, scenario.name, bounded ? "Bounded(" + queueCapacity + ")" : "Unbounded",
                elapsed / 1e6, 
                count * 1e9 / elapsed,
                meanDuration(firstStart, firstEnd), meanDuration(secondStart, secondEnd),
                queue.putNanos.sum() / (double) count / 1e6,
                queue.takeNanos.sum() / (double) count / 1e6,
                samples[1] / (double) samples[0], samples[2], (double) samples[2],
                initialHeap / 1048576.0, samples[3] / 1048576.0,
                cpuStart < 0 || cpuEnd < 0 ? Double.NaN : (cpuEnd - cpuStart) / elapsed * 100);
    }

    private static long heap() {
        return ManagementFactory.getMemoryMXBean().getHeapMemoryUsage().getUsed();
    }

    private static void verifyConcurrency(long[] starts, long[] ends, int workers) {
        long[] sortedStarts = starts.clone(), sortedEnds = ends.clone();
        Arrays.sort(sortedStarts);
        Arrays.sort(sortedEnds);
        int completed = 0;
        for (int started = 0; started < sortedStarts.length; started++) {
            while (completed < sortedEnds.length && sortedEnds[completed] <= sortedStarts[started]) {
                completed++;
            }
            assertTrue(started + 1 - completed <= workers, "단계별 동시 실행 수 제한 확인");
        }
    }

    private static double meanDuration(long[] starts, long[] ends) {
        long total = 0;
        for (int id = 0; id < starts.length; id++) total += ends[id] - starts[id];
        return total / (double) starts.length / 1e6;
    }

    private static final class ObservedQueue<T> extends LinkedBlockingQueue<T> {
        final LongAdder putNanos = new LongAdder(), takeNanos = new LongAdder();
        final LongAdder putCount = new LongAdder(), takeCount = new LongAdder();

        ObservedQueue(int capacity) { super(capacity); }

        @Override
        public void put(T value) throws InterruptedException {
            long start = System.nanoTime();
            super.put(value);
            putNanos.add(System.nanoTime() - start);
            putCount.increment();
        }

        @Override
        public T take() throws InterruptedException {
            long start = System.nanoTime();
            T value = super.take();
            takeNanos.add(System.nanoTime() - start);
            takeCount.increment();
            return value;
        }
    }

    private static void pause(int millis) {
        try { Thread.sleep(millis); }
        catch (InterruptedException exception) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException(exception);
        }
    }
}

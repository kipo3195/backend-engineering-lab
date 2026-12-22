import com.sun.management.OperatingSystemMXBean;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.lang.management.ManagementFactory;
import java.util.List;
import java.util.Locale;
import java.util.concurrent.*;
import java.util.function.Function;
import java.util.stream.IntStream;

import static org.junit.jupiter.api.Assertions.*;

@Tag("measurement")
public class Measurement001Test {
    private static final int COUNT = 100;
    private static final OperatingSystemMXBean OS =
            (OperatingSystemMXBean) ManagementFactory.getOperatingSystemMXBean();

    private record Result(double makespan, double throughput, double latency,
                          double firstUtil, double secondUtil, double cpu, double heap) {
        void print(String round, String mode) {
            System.out.printf(Locale.ROOT, "%s,%s,%.3f,%.3f,%.3f,%.3f,%.3f,%.3f,%.3f%n",
                    round, mode, makespan, throughput, latency, firstUtil, secondUtil, cpu, heap);
        }
    }

    @Test
    @Timeout(value = 3, unit = TimeUnit.MINUTES)
    void compareSequentialAndPipeline() throws Exception {
        System.out.printf("ENV os=%s %s arch=%s java=%s vendor=%s processors=%d%n",
                System.getProperty("os.name"), System.getProperty("os.version"),
                System.getProperty("os.arch"), System.getProperty("java.version"),
                System.getProperty("java.vendor"), OS.getAvailableProcessors());
        run(false, 10);
        run(true, 10);
        System.out.println("Round,Mode,Makespan(ms),Throughput(ops/s),Mean latency(ms),Stage1(%),Stage2(%),Process CPU(% of one core),Peak sampled heap(MiB)");
        for (int round = 1; round <= 3; round++) {
            for (boolean pipeline : round % 2 == 1 ? new boolean[]{false, true} : new boolean[]{true, false}) {
                run(pipeline, COUNT).print(Integer.toString(round), pipeline ? "Pipeline" : "Sequential");
            }
        }
    }

    private static Result run(boolean pipeline, int count) throws Exception {
        List<Integer> requests = IntStream.range(0, count).boxed().toList();
        long[] firstStart = new long[count];
        long[] firstEnd = new long[count];
        long[] secondStart = new long[count];
        long[] completed = new long[count];
        Function<Integer, Integer> first = id -> {
            firstStart[id] = System.nanoTime();
            pause();
            firstEnd[id] = System.nanoTime();
            return id;
        };
        Function<Integer, Integer> second = id -> {
            secondStart[id] = System.nanoTime();
            pause();
            completed[id] = System.nanoTime();
            return id;
        };
        ScheduledExecutorService sampler = Executors.newSingleThreadScheduledExecutor();
        java.util.concurrent.atomic.AtomicLong peakHeap = new java.util.concurrent.atomic.AtomicLong();
        Runnable sample = () -> peakHeap.accumulateAndGet(
                ManagementFactory.getMemoryMXBean().getHeapMemoryUsage().getUsed(), Math::max);
        sample.run();
        ScheduledFuture<?> sampling = sampler.scheduleAtFixedRate(sample, 0, 10, TimeUnit.MILLISECONDS);
        long cpuStart = OS.getProcessCpuTime();
        long start = System.nanoTime();
        List<Integer> results;
        long end;
        long cpuEnd;
        try {
            results = pipeline
                    ? new PipelineProcessor(1, 1, 2).process(requests, first, second)
                    : sequential(requests, first, second);
            end = System.nanoTime();
            cpuEnd = OS.getProcessCpuTime();
            sample.run();
        } finally {
            sampling.cancel(false);
            sampler.shutdownNow();
            assertTrue(sampler.awaitTermination(5, TimeUnit.SECONDS));
        }
        assertEquals(requests, results.stream().sorted().toList(), "누락·중복 및 데이터 전달 확인");
        long firstBusy = 0, secondBusy = 0, latency = 0;
        for (int id : requests) {
            assertTrue(firstStart[id] >= start);
            assertTrue(secondStart[id] >= firstEnd[id], "개별 작업의 단계 의존 관계");
            assertTrue(completed[id] <= end);
            if (!pipeline && id > 0) assertTrue(firstStart[id] >= completed[id - 1]);
            firstBusy += firstEnd[id] - firstStart[id];
            secondBusy += completed[id] - secondStart[id];
            latency += completed[id] - start;
        }
        double elapsed = end - start;
        double cpu = cpuStart < 0 || cpuEnd < 0 ? Double.NaN : (cpuEnd - cpuStart) / elapsed * 100;
        return new Result(elapsed / 1e6, count * 1e9 / elapsed, latency / (double) count / 1e6,
                firstBusy / elapsed * 100, secondBusy / elapsed * 100, cpu, peakHeap.get() / 1048576.0);
    }

    // 두 전용 Worker와 동일한 bounded queue를 사용하되, 작업별 후행 완료를 기다린다.
    private static List<Integer> sequential(List<Integer> requests, Function<Integer, Integer> first,
                                            Function<Integer, Integer> second) throws Exception {
        ExecutorService firstWorker = Executors.newSingleThreadExecutor();
        ExecutorService secondWorker = Executors.newSingleThreadExecutor();
        BlockingQueue<Integer> queue = new ArrayBlockingQueue<>(2);
        java.util.ArrayList<Integer> results = new java.util.ArrayList<>();
        try {
            for (int request : requests) {
                firstWorker.submit(() -> { queue.put(first.apply(request)); return null; }).get();
                results.add(secondWorker.submit(() -> second.apply(queue.take())).get());
            }
            assertTrue(queue.isEmpty());
            return results;
        } finally {
            firstWorker.shutdownNow();
            secondWorker.shutdownNow();
            assertTrue(firstWorker.awaitTermination(5, TimeUnit.SECONDS));
            assertTrue(secondWorker.awaitTermination(5, TimeUnit.SECONDS));
        }
    }

    private static void pause() {
        try {
            Thread.sleep(100);
        } catch (InterruptedException exception) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException(exception);
        }
    }
}

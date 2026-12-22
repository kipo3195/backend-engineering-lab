import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.util.List;
import java.util.Locale;
import java.util.concurrent.*;
import java.util.concurrent.atomic.LongAdder;
import java.util.stream.IntStream;

import static org.junit.jupiter.api.Assertions.*;

@Tag("measurement")
public class Measurement002Test {
    private record Workers(int first, int second) {}
    private record Scenario(String name, int firstMillis, int secondMillis) {}
    private static final List<Workers> CONFIGURATIONS = List.of(
            new Workers(1, 1), new Workers(2, 1), new Workers(4, 1), new Workers(8, 1),
            new Workers(1, 2), new Workers(1, 4), new Workers(1, 8),
            new Workers(2, 2), new Workers(4, 4), new Workers(8, 8));

    @Test
    @Timeout(value = 20, unit = TimeUnit.MINUTES)
    void compareStageTimesAndWorkers() throws Exception {
        System.out.printf("ENV os=%s %s arch=%s java=%s processors=%d%n",
                System.getProperty("os.name"), System.getProperty("os.version"),
                System.getProperty("os.arch"), System.getProperty("java.version"),
                Runtime.getRuntime().availableProcessors());
        List<Scenario> scenarios = List.of(new Scenario("Equal", 100, 100),
                new Scenario("FirstSlow", 200, 100), new Scenario("SecondSlow", 100, 200));
        for (Scenario scenario : scenarios) run(scenario, new Workers(8, 8), 8, false);
        // Makespan | Throughput | Stage1 | Stage2 | put | take | sampled queue | Max sampled queue
        System.out.println("Scenario,W1,W2,Makespan(ms),Throughput(ops/s),Stage1(%),Stage2(%),Mean put(ms),Mean take(ms),Mean sampled queue,Max sampled queue");
        for (Scenario scenario : scenarios) {
            for (Workers workers : CONFIGURATIONS) run(scenario, workers, 200, true);
        }
    }

    private static void run(Scenario scenario, Workers workers, int count, boolean report) throws Exception {
        List<Integer> requests = IntStream.range(0, count).boxed().toList();
        long[] firstStart = new long[count], firstEnd = new long[count];
        long[] secondStart = new long[count], secondEnd = new long[count];
        ObservedQueue<Integer> queue = new ObservedQueue<>(5);
        PipelineProcessor processor = new PipelineProcessor(workers.first, workers.second, 5) {
            @Override
            @SuppressWarnings("unchecked")
            <T> BlockingQueue<T> createQueue(int capacity) {
                // 이 실행에서는 단계 사이에 Integer ID만 전달한다.
                return (BlockingQueue<T>) queue;
            }
        };
        ScheduledExecutorService sampler = Executors.newSingleThreadScheduledExecutor();
        // Queue 샘플 통계는 sampler 스레드에서만 갱신한다.
        long[] samples = new long[3]; // 횟수, 크기 합, 최대 크기
        CountDownLatch samplerReady = new CountDownLatch(1);
        sampler.submit(samplerReady::countDown).get();
        assertTrue(samplerReady.await(5, TimeUnit.SECONDS));
        long start = System.nanoTime();
        ScheduledFuture<?> sampling = sampler.scheduleAtFixedRate(() -> {
            int size = queue.size();
            samples[0]++;
            samples[1] += size;
            samples[2] = Math.max(samples[2], size);
        }, 0, 5, TimeUnit.MILLISECONDS);
        List<Integer> results;
        long end;
        try {
            results = processor.process(requests, id -> {
                firstStart[id] = System.nanoTime();
                pause(scenario.firstMillis);
                firstEnd[id] = System.nanoTime();
                return id;
            }, id -> {
                secondStart[id] = System.nanoTime();
                pause(scenario.secondMillis);
                secondEnd[id] = System.nanoTime();
                return id;
            });
            end = System.nanoTime();
        } finally {
            sampling.cancel(false);
            sampler.shutdown();
            assertTrue(sampler.awaitTermination(5, TimeUnit.SECONDS));
        }
        assertEquals(requests, results.stream().sorted().toList(), "누락·중복 및 ID 전달 확인");
        assertEquals(count, queue.putCount.sum());
        assertEquals(count, queue.takeCount.sum());
        assertTrue(queue.isEmpty());
        assertTrue(samples[0] > 0);
        assertTrue(samples[2] <= 5);
        long firstBusy = 0, secondBusy = 0;
        for (int id : requests) {
            assertTrue(firstStart[id] >= start);
            assertTrue(firstEnd[id] >= firstStart[id]);
            assertTrue(secondStart[id] >= firstEnd[id], "선행 완료 이후 후행 실행");
            assertTrue(secondEnd[id] >= secondStart[id] && secondEnd[id] <= end);
            firstBusy += firstEnd[id] - firstStart[id];
            secondBusy += secondEnd[id] - secondStart[id];
        }
        // elapsed는 나노초의 형태이므로 1e6(1,000,000)으로 나눠서 계산
        double elapsed = end - start;


         // Makespan | Throughput | Stage1 | Stage2 | put | take | sampled queue | Max sampled queue

        if (report) System.out.printf(Locale.ROOT,
                "%s,%d,%d,%.3f,%.3f,%.3f,%.3f,%.3f,%.3f,%.3f,%d%n",
                scenario.name, workers.first, workers.second, 
                elapsed / 1e6, // Makespan 종료 - 시작 시간
                count * 1e9 / elapsed, // Throughput
                firstBusy / elapsed / workers.first * 100,  // Stage1 첫번째 단계의 종료 - 시작 시간의 총합 / 현재 시점의 작업 수행 워커 수 * 100
                secondBusy / elapsed / workers.second * 100, // Stage2 두번째 단계의 종료 - 시작 시간의 총합 / 현재 시점의 작업 수행 워커 수 * 100
                queue.putNanos.sum() / (double) count / 1e6, // put  put을 수행할때 측정. putNanos.add(System.nanoTime() - start)의 총합 / 요청 수 
                queue.takeNanos.sum() / (double) count / 1e6, // take  take를 수행할때 측정. takeNanos.add(System.nanoTime() - start)의 총합 / 요청 수 
                samples[1] / (double) samples[0], // sampled queue
                samples[2] // Max sampled queue
            );
    }

    private static final class ObservedQueue<T> extends ArrayBlockingQueue<T> {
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
        try {
            Thread.sleep(millis);
        } catch (InterruptedException exception) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException(exception);
        }
    }
}

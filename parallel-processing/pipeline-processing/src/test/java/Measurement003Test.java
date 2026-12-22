import com.sun.management.OperatingSystemMXBean;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.lang.management.ManagementFactory;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.Set;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicIntegerArray;
import java.util.concurrent.atomic.LongAdder;
import java.util.stream.IntStream;

import static org.junit.jupiter.api.Assertions.*;

@Tag("measurement")
public class Measurement003Test {
    private static final OperatingSystemMXBean OS =
            (OperatingSystemMXBean) ManagementFactory.getOperatingSystemMXBean();

    @Test
    @Timeout(value = 2, unit = TimeUnit.MINUTES)
    void compareRequestThreadsAndPipeline() throws Exception {
        System.out.printf("ENV os=%s %s arch=%s java=%s vendor=%s processors=%d%n",
                System.getProperty("os.name"), System.getProperty("os.version"),
                System.getProperty("os.arch"), System.getProperty("java.version"),
                System.getProperty("java.vendor"), OS.getAvailableProcessors());
        run(false, 4, 0);
        run(true, 4, 0);
        System.out.println("Round,Mode,Makespan(ms),Throughput(ops/s),First(ms/op),Second(ms/op),Worker threads(total),Peak live workers,Mean waiting threads,Max waiting threads,Mean waiting jobs,Max waiting jobs,Acquire1(ms/op),Acquire2(ms/op),Put(ms/op),Take(ms/op),Max put waiters,CPU(% of one core),Peak heap(MiB)");
        for (int round = 1; round <= 3; round++) {
            for (boolean pipeline : round % 2 == 1 ? new boolean[]{false, true} : new boolean[]{true, false}) {
                run(pipeline, 50, round);
            }
        }
    }

    private static void run(boolean pipeline, int count, int round) throws Exception {
        List<Integer> requests = IntStream.range(0, count).boxed().toList();
        Observation observation = new Observation(count);
        ObservedQueue<Integer> queue = new ObservedQueue<>(observation);
        ScheduledExecutorService sampler = Executors.newSingleThreadScheduledExecutor();
        sampler.submit(() -> {}).get();
        observation.sample();
        long cpuStart = OS.getProcessCpuTime();
        long start = System.nanoTime();
        ScheduledFuture<?> sampling = sampler.scheduleAtFixedRate(observation::sample, 0, 5, TimeUnit.MILLISECONDS);
        List<Integer> results;
        long end, cpuEnd;
        try {
            if (pipeline) {
                PipelineProcessor processor = new PipelineProcessor(1, 1, 1) {
                    @Override
                    @SuppressWarnings("unchecked")
                    <T> BlockingQueue<T> createQueue(int capacity) {
                        return (BlockingQueue<T>) queue;
                    }
                };
                results = processor.process(requests, id -> observation.stage(id, true),
                        id -> observation.stage(id, false));
            } else {
                results = locked(requests, observation);
            }
            end = System.nanoTime();
            cpuEnd = OS.getProcessCpuTime();
        } finally {
            sampling.cancel(false);
            sampler.shutdown();
            assertTrue(sampler.awaitTermination(5, TimeUnit.SECONDS));
        }
        observation.sample();
        assertEquals(requests, results.stream().sorted().toList(), "ID의 누락·중복 확인");
        assertEquals(pipeline ? 2 : count, observation.workers.size());
        for (int id : requests) {
            assertEquals(4, observation.states.get(id));
            assertTrue(observation.firstStart[id] >= start);
            assertTrue(observation.firstEnd[id] >= observation.firstStart[id]);
            assertTrue(observation.secondStart[id] >= observation.firstEnd[id]);
            assertTrue(observation.secondEnd[id] >= observation.secondStart[id]);
            assertTrue(observation.secondEnd[id] <= end);
        }
        // 단계별 최대 동시 실행 수가 1인지 실행 구간으로 검증한다.
        for (int left = 0; left < count; left++) {
            for (int right = left + 1; right < count; right++) {
                assertTrue(observation.firstEnd[left] <= observation.firstStart[right]
                        || observation.firstEnd[right] <= observation.firstStart[left]);
                assertTrue(observation.secondEnd[left] <= observation.secondStart[right]
                        || observation.secondEnd[right] <= observation.secondStart[left]);
            }
        }
        assertTrue(observation.maxPutWaiters <= 1);
        if (pipeline) {
            assertEquals(count, queue.putCount.sum());
            assertEquals(count, queue.takeCount.sum());
            assertTrue(queue.isEmpty());
        }
        if (round == 0) return;
        double elapsed = end - start;
        double cpu = cpuStart < 0 || cpuEnd < 0 ? Double.NaN : (cpuEnd - cpuStart) / elapsed * 100;
        System.out.printf(Locale.ROOT,
                "%d,%s,%.3f,%.3f,%.3f,%.3f,%d,%d,%.3f,%d,%.3f,%d,%.3f,%.3f,%.3f,%.3f,%d,%.3f,%.3f%n",
                round, pipeline ? "Pipeline" : "Lock", elapsed / 1e6, count * 1e9 / elapsed,
                meanDuration(observation.firstStart, observation.firstEnd),
                meanDuration(observation.secondStart, observation.secondEnd),
                observation.workers.size(), observation.maxLive,
                observation.waitingThreads / (double) observation.samples, observation.maxWaitingThreads,
                observation.waitingJobs / (double) observation.samples, observation.maxWaitingJobs,
                pipeline ? Double.NaN : observation.acquireFirst.sum() / (double) count / 1e6,
                pipeline ? Double.NaN : observation.acquireSecond.sum() / (double) count / 1e6,
                pipeline ? queue.putNanos.sum() / (double) count / 1e6 : Double.NaN,
                pipeline ? queue.takeNanos.sum() / (double) count / 1e6 : Double.NaN,
                observation.maxPutWaiters, cpu, observation.peakHeap / 1048576.0);
    }

    private static List<Integer> locked(List<Integer> requests, Observation observation) throws Exception {
        Semaphore first = new Semaphore(1), second = new Semaphore(1);
        ExecutorService executor = Executors.newFixedThreadPool(requests.size(), task -> {
            Thread thread = new Thread(task);
            observation.workers.add(thread);
            return thread;
        });
        try {
            List<Future<Integer>> futures = new ArrayList<>();
            for (int id : requests) futures.add(executor.submit(() -> {
                acquire(first, observation.acquireFirst, observation);
                try { observation.stage(id, true); } finally { first.release(); }
                acquire(second, observation.acquireSecond, observation);
                try { return observation.stage(id, false); } finally { second.release(); }
            }));
            List<Integer> results = new ArrayList<>();
            for (Future<Integer> future : futures) results.add(future.get());
            return results;
        } finally {
            executor.shutdownNow();
            assertTrue(executor.awaitTermination(5, TimeUnit.SECONDS));
        }
    }

    private static void acquire(Semaphore semaphore, LongAdder nanos, Observation observation)
            throws InterruptedException {
        Thread thread = Thread.currentThread();
        observation.waitCalls.add(thread);
        long start = System.nanoTime();
        try { semaphore.acquire(); }
        finally {
            nanos.add(System.nanoTime() - start);
            observation.waitCalls.remove(thread);
        }
    }

    private static double meanDuration(long[] starts, long[] ends) {
        long total = 0;
        for (int id = 0; id < starts.length; id++) total += ends[id] - starts[id];
        return total / (double) starts.length / 1e6;
    }

    private static class Observation {
        // 0: 선행 진입 전, 1: 선행 실행, 2: 단계 사이, 3: 후행 실행, 4: 완료
        final AtomicIntegerArray states;
        final long[] firstStart, firstEnd, secondStart, secondEnd;
        final Set<Thread> workers = ConcurrentHashMap.newKeySet();
        final Set<Thread> waitCalls = ConcurrentHashMap.newKeySet();
        final Set<Thread> putCalls = ConcurrentHashMap.newKeySet();
        final LongAdder acquireFirst = new LongAdder(), acquireSecond = new LongAdder();
        long samples, waitingThreads, waitingJobs, peakHeap;
        int maxLive, maxWaitingThreads, maxWaitingJobs, maxPutWaiters;

        Observation(int count) {
            states = new AtomicIntegerArray(count);
            firstStart = new long[count]; firstEnd = new long[count];
            secondStart = new long[count]; secondEnd = new long[count];
        }

        int stage(int id, boolean first) {
            workers.add(Thread.currentThread());
            states.set(id, first ? 1 : 3);
            (first ? firstStart : secondStart)[id] = System.nanoTime();
            try { Thread.sleep(100); }
            catch (InterruptedException exception) {
                Thread.currentThread().interrupt();
                throw new IllegalStateException(exception);
            }
            (first ? firstEnd : secondEnd)[id] = System.nanoTime();
            states.set(id, first ? 2 : 4);
            return id;
        }

        void sample() {
            int pending = 0;
            for (int id = 0; id < states.length(); id++) {
                int state = states.get(id);
                if (state == 0 || state == 2) pending++;
            }
            int waiting = (int) waitCalls.stream().filter(Observation::parked).count();
            int putting = (int) putCalls.stream().filter(Observation::parked).count();
            int live = (int) workers.stream().filter(Thread::isAlive).count();
            samples++;
            waitingThreads += waiting; waitingJobs += pending;
            maxWaitingThreads = Math.max(maxWaitingThreads, waiting);
            maxWaitingJobs = Math.max(maxWaitingJobs, pending);
            maxPutWaiters = Math.max(maxPutWaiters, putting);
            maxLive = Math.max(maxLive, live);
            peakHeap = Math.max(peakHeap, ManagementFactory.getMemoryMXBean().getHeapMemoryUsage().getUsed());
        }

        static boolean parked(Thread thread) {
            Thread.State state = thread.getState();
            return state == Thread.State.WAITING || state == Thread.State.TIMED_WAITING
                    || state == Thread.State.BLOCKED;
        }
    }

    private static class ObservedQueue<T> extends ArrayBlockingQueue<T> {
        final Observation observation;
        final LongAdder putNanos = new LongAdder(), takeNanos = new LongAdder();
        final LongAdder putCount = new LongAdder(), takeCount = new LongAdder();

        ObservedQueue(Observation observation) { super(1); this.observation = observation; }

        @Override
        public void put(T value) throws InterruptedException {
            Thread thread = Thread.currentThread();
            observation.workers.add(thread);
            observation.putCalls.add(thread);
            observation.waitCalls.add(thread);
            long start = System.nanoTime();
            try { super.put(value); putCount.increment(); }
            finally {
                putNanos.add(System.nanoTime() - start);
                observation.waitCalls.remove(thread);
                observation.putCalls.remove(thread);
            }
        }

        @Override
        public T take() throws InterruptedException {
            Thread thread = Thread.currentThread();
            observation.workers.add(thread);
            observation.waitCalls.add(thread);
            long start = System.nanoTime();
            try { T value = super.take(); takeCount.increment(); return value; }
            finally {
                takeNanos.add(System.nanoTime() - start);
                observation.waitCalls.remove(thread);
            }
        }
    }
}

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.util.Arrays;
import java.util.List;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.function.BooleanSupplier;
import java.util.stream.IntStream;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

public class PipelineBackpressureTest {
    private static final int TASK_COUNT = 10;
    private static final int WORKERS = 2;
    private static final int QUEUE_CAPACITY = 2;

    private enum Stage { FIRST, SECOND }
    private record Execution(int taskId, Stage stage, long startedNanos, long completedNanos) {}

    @Test
    @Timeout(30)
    @DisplayName("TC-004: Queue 용량을 제한하고 포화 시 삽입 대기 후 여유 공간 발생 시 재개한다")
    void shouldBoundQueueAndResumeBlockedProducersAfterConsumersDrain() throws Exception {
        ObservedProcessor processor = new ObservedProcessor();
        List<Integer> requests = IntStream.rangeClosed(1, TASK_COUNT).boxed().toList();
        ConcurrentLinkedQueue<Execution> history = new ConcurrentLinkedQueue<>();

        CountDownLatch consumersStarted = new CountDownLatch(WORKERS);
        CountDownLatch releaseConsumers = new CountDownLatch(1);
        ExecutorService runner = Executors.newSingleThreadExecutor();
        
        // 비동기 로직이니까 그냥 별도 스레드로 수행된다고 생각해보자
        Future<List<Integer>> processing = runner.submit(() -> processor.process(requests,
                taskId -> executeStage(taskId, Stage.FIRST, 100, history),

                // secondStage.apply(...);
                taskId -> {
                    consumersStarted.countDown();

                    // 첫 두개의 작업을 queue에서 take하고 막혀버림. -> releaseConsumers가 countDown 되지 않았으므로 
                    await(releaseConsumers, "후행 Worker 재개 신호 대기 시간 초과");
                    return executeStage(taskId, Stage.SECOND, 200, history);
                }));

        try {
            // 2개의 워커에 의해 secondStage.apply()가 실행되고 await(releaseConsumers, .. 에 걸리는 동안 
            // consumersStarted을 5초동안 기다리므로 consumersStarted에 대한 countDown은 해소된 상태이므로 True
            // LEARNING-NOTE: await(5, SECONDS)는 5초를 반드시 기다리는 것이 아니라 최대 5초 대기한다.
            // 그 안에 두 countDown으로 카운트가 0이 되어야 true이며, 시간 경과만으로 true가 되지 않는다.
            // countDown은 후행 람다 진입 신호이고, 두 Worker가 이미 await에 도달했다는 직접 증거는 아니다.
            // History: 2026-12-22-001
            assertTrue(consumersStarted.await(5, TimeUnit.SECONDS), "후행 Worker 2개가 시작되어야 한다");
            ObservedQueue<?> queue = processor.queue;

            // 포화여부를 확인하는 코드가 아니라 전체 용량이 2인지 확인하는 코드 
            assertEquals(QUEUE_CAPACITY, queue.size() + queue.remainingCapacity());

            // 중간 단계의 결과를 저장하는 queue가 BlockingQueue 형태인데 그걸 상속받아서 커스텀 큐를 생성하고 
            // 동일한 put 메소드를 오버로딩 해서 상태를 관찰 할 수 있는 형태로 기능을 추가해버림. 
            // 그러니까 그 중간 상태를 저장하는 큐에 실제로 put을 호출해서 대기하고 있는 워커의 수를 명시적으로 파악 할 수 있음
            // LEARNING-NOTE: ObservedQueue는 BlockingQueue 인터페이스가 아니라 ArrayBlockingQueue를 상속한다.
            // 같은 시그니처의 put을 재정의하므로 오버라이딩이다. 오버로딩과 구분하여 재검토.
            // put 시도 기록만으로 대기를 판단하지 않고, 미완료·WAITING·put 스택을 함께 확인한다.
            // History: 2026-12-22-001
            // LEARNING-NOTE: 람다로 조건 검사 함수(BooleanSupplier)를 전달하고,
            // getAsBoolean() 호출마다 현재 Worker 상태를 다시 평가하는 원리 재검토.
            // History: 2026-12-22-001
            awaitCondition(() -> queue.blockedPuts().size() == WORKERS);

            List<? extends PutAttempt<?>> blocked = queue.blockedPuts();
            assertEquals(WORKERS, blocked.size(), "선행 Worker 2개가 모두 삽입 대기해야 한다");

            assertEquals(QUEUE_CAPACITY, queue.size(), "후행 Worker 대기 중 Queue가 포화되어야 한다");
            assertEquals(WORKERS + QUEUE_CAPACITY + WORKERS, history.size(),
                    "후행 처리 중 2건 + Queue 2건 + 삽입 대기 2건 이후 선행 단계가 진행하면 안 된다");

            // 2 + 2  
            assertEquals(WORKERS + QUEUE_CAPACITY,
                // 삽입 대기 시 attempt.completedNanos = System.nanoTime();이니까 지금 Queue에 put시도는 4개였을 것 2개 넣고 빼고 2개 넣은 상태이므로..
                // LEARNING-NOTE: completedNanos는 super.put이 정상 반환한 뒤 기록하며, 삽입 대기 중에는 0이다.
                // 여기서 세는 것은 시도 수가 아니라 완료 기록 수 4건이다. 총 시도는 대기 2건을 포함해 6건이다.
                // History: 2026-12-22-001
                    queue.puts.stream().filter(attempt -> attempt.completedNanos != 0).count(),
                    "포화 시 대기 중인 결과는 아직 삽입되지 않아야 한다");
            assertFalse(processing.isDone(), "포화 상태에서 작업이 유실되거나 비정상 종료하면 안 된다");

            long releasedNanos = System.nanoTime();

            // 큐가 꽉찬 상태 + 후행 worker의 작업대기 await(releaseConsumers, "후행 Worker 재개 신호 대기 시간 초과");를 풀어줌
            releaseConsumers.countDown();

            List<Integer> results = processing.get(10, TimeUnit.SECONDS);

            // 요청과 결과가 동일한지 검증 
            assertEquals(requests, results.stream().sorted().toList(), "10건 모두 누락 및 중복 없이 완료되어야 한다");
            
            // 실제로 put하지 않고 대기하고 있는 상태라면 attempt.completedNanos는 0임.
            // 이 시점은 releasedNanos 즉, releaseConsumers.countDown();의 직전 상황이므로 
            // 후속 작업의 해소를 풀어주는 상황 = Queue에서 데이터를 빼내는 상황 이므로 
            // attempt.completedNanos는 실제로 queue에 put을 성공했던 애들에 대한 시간이므로 (성공한 2건은 blocked에 포함되지 않습니다. - 이미 삽입에 성공한 건은 completedNanos != 0이므로 isBlocked()에서 제외됨..)
            // LEARNING-NOTE: 이 반복문은 processing.get 이후, 전체 처리가 완료된 시점에 실행된다.
            // releasedNanos만 해제 직전의 기준 시각이다. countDown 자체가 take를 수행하지는 않는다.
            // 후행 Worker가 현재 작업을 끝내고 다음 take로 공간을 만들면 대기하던 put이 재개된다.
            // blocked는 해제 전에 수집한 두 PutAttempt 객체의 참조이며, 완료 시각은 이후 갱신된 값을 읽는다.
            // 해제 전 삽입 완료는 총 4건으로, 이들은 모두 blocked에서 제외된다.
            // History: 2026-12-22-001
            for (PutAttempt<?> attempt : blocked) {
                assertTrue(attempt.completedNanos >= releasedNanos,
                        "작업 " + attempt.value + "의 대기 중 삽입이 후행 Worker 재개 후 완료되어야 한다");
            }
            assertEquals(requests, queue.puts.stream().map(attempt -> (Integer) attempt.value).sorted().toList(),
                    "각 요청은 정확히 한 번 삽입되어야 한다");
            assertTrue(queue.puts.stream().allMatch(attempt -> attempt.completedNanos != 0),
                    "모든 삽입 시도가 완료되어야 한다");
            assertEquals(requests, queue.taken.stream().map(value -> (Integer) value).sorted().toList(),
                    "각 요청은 정확히 한 번 추출되어야 한다");
            assertTrue(queue.sizes.stream().allMatch(size -> size >= 0 && size <= QUEUE_CAPACITY),
                    () -> "관측된 Queue 크기가 용량을 초과하면 안 된다: " + queue.sizes);
            assertTrue(queue.sizes.contains(QUEUE_CAPACITY), "실제 포화 크기가 관측되어야 한다");
            assertEquals(0, queue.size(), "완료 후 Queue가 비어 있어야 한다");

            assertEquals(TASK_COUNT * 2, history.size());
            for (int taskId : requests) {
                Execution first = onlyExecution(history, taskId, Stage.FIRST);
                Execution second = onlyExecution(history, taskId, Stage.SECOND);
                assertTrue(first.completedNanos() <= second.startedNanos(),
                        "작업 " + taskId + "의 선행 단계 완료 후 후행 단계가 실행되어야 한다");
            }
        } finally {
            releaseConsumers.countDown();
            processing.cancel(true);
            runner.shutdownNow();
            assertTrue(runner.awaitTermination(5, TimeUnit.SECONDS), "테스트 실행 스레드 종료 시간 초과");
        }
    }

    private static class ObservedProcessor extends PipelineProcessor {
        private volatile ObservedQueue<?> queue;

        ObservedProcessor() {
            super(WORKERS, WORKERS, QUEUE_CAPACITY);
        }

        @Override
        <T> BlockingQueue<T> createQueue(int capacity) {
            ObservedQueue<T> observed = new ObservedQueue<>(capacity);
            queue = observed;
            return observed;
        }
    }

    private static class PutAttempt<T> {
        private final T value;
        private final Thread thread = Thread.currentThread();
        private volatile long completedNanos;

        PutAttempt(T value) {
            this.value = value;
        }

        boolean isBlocked() {
            return completedNanos == 0 && thread.getState() == Thread.State.WAITING
                    && Arrays.stream(thread.getStackTrace()).anyMatch(frame ->
                    frame.getClassName().equals(ArrayBlockingQueue.class.getName())
                            && frame.getMethodName().equals("put"));
        }
    }

    // put/take의 의미를 바꾸지 않고 실제 ArrayBlockingQueue에 위임한다.
    private static class ObservedQueue<T> extends ArrayBlockingQueue<T> {
        private final ConcurrentLinkedQueue<PutAttempt<T>> puts = new ConcurrentLinkedQueue<>();
        private final ConcurrentLinkedQueue<T> taken = new ConcurrentLinkedQueue<>();
        private final ConcurrentLinkedQueue<Integer> sizes = new ConcurrentLinkedQueue<>();

        ObservedQueue(int capacity) {
            super(capacity);
        }

        @Override
        public void put(T value) throws InterruptedException {
            PutAttempt<T> attempt = new PutAttempt<>(value);
            puts.add(attempt);
            sizes.add(size());
            super.put(value);
            attempt.completedNanos = System.nanoTime();
            sizes.add(size());
        }

        @Override
        public T take() throws InterruptedException {
            T value = super.take();
            taken.add(value);
            sizes.add(size());
            return value;
        }

        List<PutAttempt<T>> blockedPuts() {
            return puts.stream().filter(PutAttempt::isBlocked).toList();
        }
    }

    private static int executeStage(int taskId, Stage stage, long millis,
                                    ConcurrentLinkedQueue<Execution> history) {
        long startedNanos = System.nanoTime();
        try {
            Thread.sleep(millis);
        } catch (InterruptedException exception) {
            Thread.currentThread().interrupt();
            throw new AssertionError("작업 " + taskId + "의 " + stage + " 처리 중 인터럽트 발생", exception);
        }
        history.add(new Execution(taskId, stage, startedNanos, System.nanoTime()));
        return taskId;
    }

    private static Execution onlyExecution(ConcurrentLinkedQueue<Execution> history, int taskId, Stage stage) {
        List<Execution> matches = history.stream()
                .filter(execution -> execution.taskId() == taskId && execution.stage() == stage).toList();
        assertEquals(1, matches.size(), "작업 " + taskId + "의 " + stage + "는 정확히 한 번 실행되어야 한다");
        return matches.get(0);
    }

    private static void await(CountDownLatch latch, String message) {
        try {
            assertTrue(latch.await(10, TimeUnit.SECONDS), message);
        } catch (InterruptedException exception) {
            Thread.currentThread().interrupt();
            throw new AssertionError(message, exception);
        }
    }

    private static void awaitCondition(BooleanSupplier condition) throws InterruptedException {
        // !condition.getAsBoolean() 를 지속적으로 판단
        // condition.getAsBoolean() 조건은 queue.blockedPuts().size() == WORKERS 일때 True
        // 즉, 큐에 put을 하면서 대기하고 있는 Worker가 2개라는 의미 
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
        while (!condition.getAsBoolean() && System.nanoTime() < deadline) {
            Thread.sleep(10);
        }
        assertTrue(condition.getAsBoolean(), "선행 Worker 2개가 Queue.put()에서 대기하지 않았다");
    }
}

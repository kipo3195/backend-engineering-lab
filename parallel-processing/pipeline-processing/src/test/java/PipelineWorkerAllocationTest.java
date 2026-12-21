import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.util.Collections;
import java.util.List;
import java.util.Set;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;
import java.util.stream.IntStream;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

public class PipelineWorkerAllocationTest {
    private static final int TASK_COUNT = 5;
    private static final int QUEUE_CAPACITY = 5;
    private static final long PROCESSING_MILLIS = 100;

    private enum Stage { FIRST, SECOND }

    private record Configuration(String name, int firstWorkers, int secondWorkers) {}
    private record Execution(int taskId, Stage stage, long threadId,
                             long startedNanos, long completedNanos) {}
    private record Allocation(Set<Long> firstThreads, Set<Long> secondThreads) {}

    @Test
    @Timeout(30)
    @DisplayName("TC-003: A(2/3), B(4/3), C(4/1)에서 단계별 Worker 수와 실행 영역을 독립적으로 유지한다")
    void shouldControlWorkerAllocationIndependentlyForEachStage() throws Exception {
        // process()는 반환 전에 모든 Worker의 작업을 기다리고 두 Executor를 종료한다.
        Allocation caseA = verifyCase(new Configuration("Case A", 2, 3));
        Allocation caseB = verifyCase(new Configuration("Case B", 4, 3));
        Allocation caseC = verifyCase(new Configuration("Case C", 4, 1));

        assertEquals(caseA.secondThreads().size(), caseB.secondThreads().size(),
                "A → B: 선행 Worker 수를 2 → 4로 변경해도 후행 Worker 수는 3으로 유지되어야 한다");
        assertEquals(caseB.firstThreads().size(), caseC.firstThreads().size(),
                "B → C: 후행 Worker 수를 3 → 1로 변경해도 선행 Worker 수는 4로 유지되어야 한다");
    }

    private static Allocation verifyCase(Configuration configuration) throws Exception {
        PipelineProcessor processor = new PipelineProcessor(
                configuration.firstWorkers(), configuration.secondWorkers(), QUEUE_CAPACITY);
        List<Integer> requests = IntStream.rangeClosed(1, TASK_COUNT).boxed().toList();
        ConcurrentLinkedQueue<Execution> history = new ConcurrentLinkedQueue<>();
        CountDownLatch firstWorkersStarted = new CountDownLatch(configuration.firstWorkers());
        CountDownLatch secondWorkersStarted = new CountDownLatch(configuration.secondWorkers());

        List<Integer> results = processor.process(requests,
                taskId -> executeStage(taskId, Stage.FIRST, firstWorkersStarted, history),
                taskId -> executeStage(taskId, Stage.SECOND, secondWorkersStarted, history));

        String context = configuration.name() + ": ";
        assertEquals(requests, results.stream().sorted().toList(),
                context + "요청 5건이 누락 및 중복 없이 완료되어야 한다");
        assertEquals(TASK_COUNT * 2, history.size(), context + "단계별 실행 이력은 총 10건이어야 한다");
        for (int taskId : requests) {
            Execution first = onlyExecutionFor(history, taskId, Stage.FIRST, context);
            Execution second = onlyExecutionFor(history, taskId, Stage.SECOND, context);
            assertTrue(first.completedNanos() <= second.startedNanos(),
                    context + "작업 " + taskId + "의 선행 단계 완료 후 후행 단계가 시작되어야 한다");
        }

        Set<Long> firstThreads = threadsFor(history, Stage.FIRST); 
        Set<Long> secondThreads = threadsFor(history, Stage.SECOND); 
        assertEquals(configuration.firstWorkers(), firstThreads.size(), 
                context + "실제 선행 Worker 수가 설정값과 일치해야 한다. 실행 이력: " + history);
        assertEquals(configuration.secondWorkers(), secondThreads.size(),
                context + "실제 후행 Worker 수가 설정값과 일치해야 한다. 실행 이력: " + history);
        assertTrue(Collections.disjoint(firstThreads, secondThreads), 
                context + "각 Worker는 자신에게 할당된 단계의 작업만 수행해야 한다. 실행 이력: " + history);
        return new Allocation(firstThreads, secondThreads);
    }

    // LEARNING-NOTE: Worker 참여 관측을 위한 검증 보조 장치.
    // 설정된 Worker 수만큼 첫 작업에 진입할 때까지 기다려, 먼저 진입한 Worker의 다음 작업 진행을 막는다.
    // 실행 이력의 고유 threadId 수로 실제 작업 참여 수를 확인한다. 생성된 전체 스레드 수를 직접 세지는 않는다.
    // 재검토 원리: CountDownLatch는 0이 된 뒤에는 반복 작업을 막지 않는다.
    // History: 2026-12-21-001
    private static int executeStage(int taskId, Stage stage, CountDownLatch workersStarted,
                                    ConcurrentLinkedQueue<Execution> history) {
        long startedNanos = System.nanoTime();
        long threadId = Thread.currentThread().getId();
        // 먼저 도착한 Worker가 다음 작업까지 처리하지 못하도록 기다려 모든 Worker의 참여를 확인한다.
        workersStarted.countDown();
        try {
            assertTrue(workersStarted.await(5, TimeUnit.SECONDS), stage + " Worker 시작 대기 시간 초과");
            Thread.sleep(PROCESSING_MILLIS);
        } catch (InterruptedException exception) {
            Thread.currentThread().interrupt();
            throw new AssertionError("작업 " + taskId + "의 " + stage + " 단계 처리 중 인터럽트 발생", exception);
        }
        history.add(new Execution(taskId, stage, threadId, startedNanos, System.nanoTime()));
        // 고유 식별자를 실제 Bounded Queue를 통해 다음 단계에 전달한다.
        return taskId;
    }

    private static Execution onlyExecutionFor(ConcurrentLinkedQueue<Execution> history,
                                               int taskId, Stage stage, String context) {
        List<Execution> matches = history.stream()
                .filter(execution -> execution.taskId() == taskId && execution.stage() == stage).toList();
        assertEquals(1, matches.size(),
                context + "작업 " + taskId + "의 " + stage + " 단계는 정확히 한 번 실행되어야 한다");
        return matches.get(0);
    }

    private static Set<Long> threadsFor(ConcurrentLinkedQueue<Execution> history, Stage stage) {
        return history.stream().filter(execution -> execution.stage() == stage)
                .map(Execution::threadId).collect(Collectors.toSet());
    }
}

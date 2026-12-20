import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.util.Collections;
import java.util.List;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.stream.Collectors;
import java.util.stream.IntStream;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

public class PipelineOverlapTest {
    private static final int TASK_COUNT = 5;
    private static final long PROCESSING_MILLIS = 100;

    private enum Stage { FIRST, SECOND }

    private record Interval(int taskId, Stage stage, long startedNanos, long completedNanos,
                            long threadId) {}

    @Test
    @Timeout(15)
    @DisplayName("TC-002: 서로 다른 작업의 선행 단계와 후행 단계가 중첩 실행된다")
    void shouldOverlapStagesOfDifferentTasks() throws Exception {
        // Given: 단계별 Worker 1개, Queue 용량 5개, 요청 5건, 단계별 처리 시간 100ms.
        PipelineProcessor processor = new PipelineProcessor(1, 1, 5);
        List<Integer> requests = IntStream.rangeClosed(1, TASK_COUNT).boxed().toList();
        ConcurrentLinkedQueue<Interval> history = new ConcurrentLinkedQueue<>();

        // When: 선행 단계의 결과(작업 식별자)를 실제 Bounded Queue를 통해 전달한다.
        List<Integer> results = processor.process(requests,
                taskId -> executeStage(taskId, Stage.FIRST, history),
                taskId -> executeStage(taskId, Stage.SECOND, history));

        // Then: 모든 요청이 완료된 후 작업별 실행 구간을 확인한다.
        assertEquals(requests, results.stream().sorted().toList(),
                "요청 5건이 누락 및 중복 없이 완료되어야 한다");
        assertEquals(TASK_COUNT * 2, history.size(), "단계별 실행 구간은 총 10건이어야 한다");

        List<Interval> firstIntervals = intervalsFor(history, Stage.FIRST);
        List<Interval> secondIntervals = intervalsFor(history, Stage.SECOND);
        for (int taskId : requests) {
            // 누락 중복 요소를 검증. 
            Interval first = onlyIntervalFor(firstIntervals, taskId);
            Interval second = onlyIntervalFor(secondIntervals, taskId);
            
            // 인덱스 간 선-후 관계를 검증
            assertTrue(first.completedNanos() <= second.startedNanos(),
                    "작업 " + taskId + "의 후행 단계는 선행 단계가 완료된 후 시작해야 한다");
        }

        // threadId를 기준으로 중복 제거 
        var firstThreads = firstIntervals.stream().map(Interval::threadId).collect(Collectors.toSet());
        var secondThreads = secondIntervals.stream().map(Interval::threadId).collect(Collectors.toSet());
        // 수행 워커가 결국 1개였는지 검증 
        assertEquals(1, firstThreads.size(), "선행 Worker는 1개여야 한다");
        assertEquals(1, secondThreads.size(), "후행 Worker는 1개여야 한다");
        // disjoint 두 컬렉션에 공통으로 존재하는 요소가 없는지 확인하는 메서드
        // equals -> 두 집합이 서로 다른가
        assertTrue(Collections.disjoint(firstThreads, secondThreads), "단계별 Worker는 분리되어야 한다");

        // 서로 다른 작업의 두 구간에서 max(시작) < min(완료)이면 실제 중첩이 존재한다.
        // 경계 시각만 같은 경우는 중첩으로 인정하지 않는다.
        boolean overlapExists = 
        firstIntervals.stream().anyMatch(first -> 
            secondIntervals.stream().anyMatch(second ->
                        first.taskId() != second.taskId() && Math.max(first.startedNanos(), second.startedNanos())
                                < Math.min(first.completedNanos(), second.completedNanos())));
        assertTrue(overlapExists,
                () -> "서로 다른 작업의 선행/후행 단계 실행 구간이 한 번도 중첩되지 않았다. 실행 이력: " + history);
    }

    private static int executeStage(int taskId, Stage stage, ConcurrentLinkedQueue<Interval> history) {
        long startedNanos = System.nanoTime();
        try {
            Thread.sleep(PROCESSING_MILLIS);
        } catch (InterruptedException exception) {
            Thread.currentThread().interrupt();
            throw new AssertionError("작업 " + taskId + "의 " + stage + " 단계 처리 중 인터럽트 발생", exception);
        }
        long completedNanos = System.nanoTime();
        history.add(new Interval(taskId, stage, startedNanos, completedNanos, Thread.currentThread().getId()));
        return taskId;
    }

    private static List<Interval> intervalsFor(ConcurrentLinkedQueue<Interval> history, Stage stage) {
        return history.stream().filter(interval -> interval.stage() == stage).toList();
    }

    private static Interval onlyIntervalFor(List<Interval> intervals, int taskId) {
        // First Interval의 list에서 request의 taskId와 일치하는 Interval의 요소를 List로화.. 

        // 1을 검증하므로써 누락, 중복 요소를 검증 
        List<Interval> matches = intervals.stream().filter(interval -> interval.taskId() == taskId).toList();
        assertEquals(1, matches.size(), "작업 " + taskId + "의 해당 단계 실행 구간은 정확히 1건이어야 한다");
        return matches.get(0);
    }
}

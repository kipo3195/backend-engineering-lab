import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.util.List;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.stream.IntStream;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

public class PipelineProcessorTest {
    private record Task(int id, String input) {}
    private record Intermediate(int taskId, String value) {}
    private record Result(int taskId, String value) {}
    private record Event(int taskId, String stage, String value, long sequence, long threadId) {}

    @Test
    @Timeout(15)
    @DisplayName("TC-001: 개별 작업의 단계 순서와 데이터 전달을 유지하며 10건을 누락 및 중복 없이 처리한다")
    void shouldPreserveStageOrderAndDataForEveryTask() throws Exception {
        // Given
        PipelineProcessor processor = new PipelineProcessor(2, 2, 10);
        List<Task> requests = IntStream.rangeClosed(1, 10)
                .mapToObj(id -> new Task(id, "input-" + id)).toList();
        ConcurrentLinkedQueue<Event> history = new ConcurrentLinkedQueue<>();
        AtomicLong sequence = new AtomicLong();
        CountDownLatch firstWorkersStarted = new CountDownLatch(2);
        CountDownLatch secondWorkersStarted = new CountDownLatch(2);

        // When
        List<Result> results = processor.process(requests, task -> {
            record(history, sequence, task.id(), "FIRST_STARTED", task.input());
            // 두 선행 Worker가 실제로 작업에 참여한 이후 처리를 진행한다.
            awaitBothWorkers(firstWorkersStarted);
            String value = "prepared(" + task.input() + ")";
            record(history, sequence, task.id(), "FIRST_COMPLETED", value);
            return new Intermediate(task.id(), value);
        }, intermediate -> {
            record(history, sequence, intermediate.taskId(), "SECOND_STARTED", intermediate.value()); // intermediate.value() = prepared(input-..)
            awaitBothWorkers(secondWorkersStarted);
            String value = "finished(" + intermediate.value() + ")";
            record(history, sequence, intermediate.taskId(), "SECOND_COMPLETED", value);
            return new Result(intermediate.taskId(), value);
        });

        // Then
        assertEquals(10, results.size(), "전체 완료 결과는 10건이어야 한다");
        assertEquals(40, history.size(), "각 작업의 단계별 시작/완료 이력은 총 40건이어야 한다");
        for (Task request : requests) {
            List<Event> events = history.stream().filter(event -> event.taskId() == request.id())
                    .sorted(java.util.Comparator.comparingLong(Event::sequence)).toList();
            
                    // 작업이 완료되는 동안 각 단계별 시작/완료 이벤트가 순차적으로 기록되어야 한다.
                    assertEquals(List.of("FIRST_STARTED", "FIRST_COMPLETED", "SECOND_STARTED", "SECOND_COMPLETED"),
                    events.stream().map(Event::stage).toList(), "작업 " + request.id() + "의 실행 순서 및 횟수");

                
            // int taskId, String stage, String value, long sequence, long threadId
            assertEquals(request.input(), events.get(0).value()); // 기록된 4번의 record 중 sequence기준으로 오름차순 정렬된 데이터의 value정보 = input-1
            String expectedIntermediate = "prepared(input-" + request.id() + ")";
            // expectedIntermediate와 value 1, 2가 모두 비교되어야 잘못된 1-2의 결과까지 검출가능함. 
            // requestId가 1인데 value 1, 2가 prepare 3으로 들어가있으면 안되는 것 처럼
            assertEquals(expectedIntermediate, events.get(1).value()); // prepared(input-1)
            assertEquals(expectedIntermediate, events.get(2).value(), "동일 작업의 선행 결과를 수신해야 한다");
            String expectedResult = "finished(" + expectedIntermediate + ")";
            assertEquals(expectedResult, events.get(3).value());
            assertEquals(List.of(new Result(request.id(), expectedResult)),
                    results.stream().filter(result -> result.taskId() == request.id()).toList(),
                    "각 요청의 결과는 정확히 한 건이어야 한다");
        }

        var firstThreads = history.stream().filter(event -> event.stage().startsWith("FIRST"))
                .map(Event::threadId).collect(java.util.stream.Collectors.toSet());
        var secondThreads = history.stream().filter(event -> event.stage().startsWith("SECOND"))
                .map(Event::threadId).collect(java.util.stream.Collectors.toSet());
        assertEquals(2, firstThreads.size(), "선행 Worker는 2개여야 한다");
        assertEquals(2, secondThreads.size(), "후행 Worker는 2개여야 한다");
        assertTrue(java.util.Collections.disjoint(firstThreads, secondThreads), "단계별 실행 스레드는 분리되어야 한다");
    }

    private static void record(ConcurrentLinkedQueue<Event> history, AtomicLong sequence,
                               int taskId, String stage, String value) {
        history.add(new Event(taskId, stage, value, sequence.incrementAndGet(), Thread.currentThread().getId()));
    }

    private static void awaitBothWorkers(CountDownLatch latch) {
        latch.countDown();
        try {
            assertTrue(latch.await(5, TimeUnit.SECONDS), "Worker 시작 대기 시간 초과");
        } catch (InterruptedException exception) {
            Thread.currentThread().interrupt();
            throw new AssertionError("Worker 시작 대기 중 인터럽트 발생", exception);
        }
    }
}

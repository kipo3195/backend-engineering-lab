import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

import static org.junit.jupiter.api.Assertions.assertAll;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

public class AsyncTaskLifecycleTest {
    private static final long TIMEOUT_SECONDS = 5;

    @Test
    @DisplayName("TC-001: 요청 종료 이후 독립적으로 작업을 실행하고 Callback 성공 응답 후 전달을 완료한다")
    void shouldExecuteTaskIndependentlyAfterRequestReturns() throws Exception {

        CountDownLatch workStarted = new CountDownLatch(1);
        CountDownLatch resumeWork = new CountDownLatch(1);
        CountDownLatch callbackReceived = new CountDownLatch(1);
        CountDownLatch acknowledgeCallback = new CountDownLatch(1);

        AtomicBoolean workCompleted = new AtomicBoolean();
        ExecutorService requestExecutor = Executors.newSingleThreadExecutor();

        try (RequestService requester = new RequestService(() -> {
            callbackReceived.countDown();
            await(acknowledgeCallback, "Callback 성공 응답 허용");
        }); TaskService worker = new TaskService(requester.callbackEndpoint(), () -> {
            workStarted.countDown();
            await(resumeWork, "작업 재개");
            workCompleted.set(true);
        })) {
            // Given: 요청 서비스만 INIT 상태를 보관한다.
            UUID taskId = requester.createTask();
            
            // 초기 상태 점검
            assertEquals(RequestService.State.INIT, requester.state(taskId));
            assertNull(worker.state(taskId));

            // When: 완료를 허용하지 않은 작업을 요청하고, 요청 처리 자체의 반환을 기다린다.
            Future<Integer> request = requestExecutor.submit(() ->
                    requester.requestTask(taskId, worker.taskEndpoint()));
                    // 호출 직후 202인지 확인 
            assertEquals(202, request.get(TIMEOUT_SECONDS, TimeUnit.SECONDS));
            await(workStarted, "작업 시작");

            // Then: 작업이 완료되기 전에 요청은 종료되고 양쪽 상태는 독립적으로 유지된다.
            assertAll(
                    () -> assertTrue(request.isDone(), "요청 처리가 종료되어야 한다"),
                    () -> assertFalse(workCompleted.get(), "작업 완료 이전에 요청이 반환되어야 한다"),
                    () -> assertFalse(worker.delivery(taskId).isDone()),
                    () -> assertEquals(RequestService.State.ACCEPTED, requester.state(taskId)), // requester는 ACCEPTED 상태로 변경되었는지 점검
                    () -> assertEquals(TaskService.State.RUNNING, worker.state(taskId)) // worker는 RUNNING 상태로 변경되었는지 점검
            );

            // 작업은 재개하되 Callback의 성공 응답은 아직 반환하지 않는다.
            resumeWork.countDown();
            await(callbackReceived, "Callback 수신 및 상태 반영");
            assertAll(
                    () -> assertTrue(workCompleted.get()),
                    () -> assertEquals(RequestService.State.FINISHED, requester.state(taskId)),
                    () -> assertEquals(TaskService.State.RUNNING, worker.state(taskId),
                            "성공 응답을 받기 전에는 DELIVERED로 변경하면 안 된다"),
                    () -> assertFalse(worker.delivery(taskId).isDone())
            );

            // 작업 완료 후 Callback 성공 응답을 반환하고, 전달이 완료되었는지 점검한다.
            acknowledgeCallback.countDown();
            // 작업 스레드의 예외도 get을 통해 테스트 실패로 전달한다.
            worker.delivery(taskId).get(TIMEOUT_SECONDS, TimeUnit.SECONDS);
            assertAll(
                    () -> assertEquals(RequestService.State.FINISHED, requester.state(taskId)),
                    () -> assertEquals(TaskService.State.DELIVERED, worker.state(taskId))
            );
        } finally {
            resumeWork.countDown();
            acknowledgeCallback.countDown();
            requestExecutor.shutdownNow();
            assertTrue(requestExecutor.awaitTermination(TIMEOUT_SECONDS, TimeUnit.SECONDS),
                    "요청 처리 스레드가 종료되어야 한다");
        }
    }

    private static void await(CountDownLatch latch, String signal) {
        try {
            assertTrue(latch.await(TIMEOUT_SECONDS, TimeUnit.SECONDS), signal + " 대기 시간 초과");
        } catch (InterruptedException exception) {
            Thread.currentThread().interrupt();
            throw new AssertionError(signal + " 대기 중 인터럽트 발생", exception);
        }
    }
}

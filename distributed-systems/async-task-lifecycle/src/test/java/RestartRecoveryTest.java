import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.time.Clock;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.assertAll;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

public class RestartRecoveryTest {
    private static final long TIMEOUT_SECONDS = 5;
    private static final String RESULT = "요약 완료\n음성 파일: audio/task-a.wav";

    @TempDir
    Path temporaryDirectory;

    @Test
    @DisplayName("TC-003: 작업 서비스 재시작 후 DB의 RUNNING 작업을 복구하고 결과를 전달한다")
    void shouldRecoverRunningTaskAfterRestart() throws Exception {
        Path database = temporaryDirectory.resolve("tasks");
        CountDownLatch workStarted = new CountDownLatch(1);
        CountDownLatch recoveryStarted = new CountDownLatch(1);
        CountDownLatch resumeRecoveredWork = new CountDownLatch(1);
        AtomicInteger executions = new AtomicInteger();

        // 요청 서비스는 중단하지 않고 작업 서비스와 DB 연결만 새로 생성한다.
        try (PollingRequestService requester = new PollingRequestService(Clock.systemUTC(), false)) {
            UUID taskId = requester.createTask();
            PollingTaskService.TaskStatus beforeRestart;
            CompletableFuture<Integer> interruptedAttempt;
            try (PersistentTaskRepository repository = new PersistentTaskRepository(database)) {
                try (PersistentTaskService worker = new PersistentTaskService(repository,
                        requester.callbackEndpoint(), id -> {
                            executions.incrementAndGet();
                            workStarted.countDown();
                            // 완료를 허용하지 않은 상태에서 서비스 종료로 인터럽트를 발생시킨다.
                            new CountDownLatch(1).await();
                            return RESULT;
                        })) {
                    assertEquals(202, requester.requestTask(taskId, worker.taskEndpoint()));
                    await(workStarted, "최초 작업 시작");
                    beforeRestart = repository.find(taskId);
                    interruptedAttempt = worker.callbackAttempt(taskId);
                    assertAll(
                            () -> assertEquals(PollingRequestService.State.ACCEPTED, requester.task(taskId).state()),
                            () -> assertEquals(PollingTaskService.State.RUNNING, beforeRestart.state()),
                            () -> assertEquals(PollingTaskService.DeliveryState.NOT_DELIVERED,
                                    beforeRestart.deliveryState()),
                            () -> assertNull(beforeRestart.result())
                    );
                }
                // 최초 실행이 실제로 중단되었으며 완료나 Callback으로 진행하지 않았는지 확인한다.
                ExecutionException failure = assertThrows(ExecutionException.class,
                        () -> interruptedAttempt.get(TIMEOUT_SECONDS, TimeUnit.SECONDS));
                assertInstanceOf(InterruptedException.class, failure.getCause());
                assertEquals(beforeRestart, repository.find(taskId));
                assertEquals(PollingRequestService.State.ACCEPTED, requester.task(taskId).state());
                assertNull(requester.task(taskId).result());
            }

            // 임의의 시간 대기 대신 종료와 재연결을 경계로 영속성을 확인한다.
            try (PersistentTaskRepository repository = new PersistentTaskRepository(database);
                 PersistentTaskService restarted = new PersistentTaskService(repository,
                         requester.callbackEndpoint(), id -> {
                             assertEquals(taskId, id);
                             executions.incrementAndGet();
                             recoveryStarted.countDown();
                             await(resumeRecoveredWork, "복구 작업 완료 허용");
                             return RESULT;
                         })) {
                assertEquals(beforeRestart, repository.find(taskId),
                        "새 DB 연결에서도 작업 식별자와 모든 상태가 유지되어야 한다");
                assertEquals(List.of(taskId), restarted.recoverRunningTasks());
                await(recoveryStarted, "복구 작업 시작");
                assertEquals(2, executions.get(), "중단된 작업을 같은 식별자로 다시 실행해야 한다");
                assertEquals(PollingRequestService.State.ACCEPTED, requester.task(taskId).state());
                assertEquals(beforeRestart, repository.find(taskId));

                resumeRecoveredWork.countDown();
                assertEquals(202, restarted.callbackAttempt(taskId).get(TIMEOUT_SECONDS, TimeUnit.SECONDS));
                assertAll(
                        () -> assertEquals(PollingRequestService.State.FINISHED, requester.task(taskId).state()),
                        () -> assertEquals(RESULT, requester.task(taskId).result()),
                        () -> assertEquals(PollingTaskService.State.FINISHED, repository.find(taskId).state()),
                        () -> assertEquals(PollingTaskService.DeliveryState.DELIVERED,
                                repository.find(taskId).deliveryState()),
                        () -> assertEquals(RESULT, repository.find(taskId).result()),
                        () -> assertTrue(repository.findRunning().isEmpty())
                );
            }

            // 전달 완료 상태와 결과도 메모리가 아닌 DB에 저장되었는지 재연결하여 확인한다.
            try (PersistentTaskRepository repository = new PersistentTaskRepository(database)) {
                assertEquals(new PollingTaskService.TaskStatus(taskId, PollingTaskService.State.FINISHED,
                        PollingTaskService.DeliveryState.DELIVERED, RESULT), repository.find(taskId));
            }
        } finally {
            resumeRecoveredWork.countDown();
        }
    }

    @Test
    @DisplayName("TC-003: 복구 대상은 RUNNING 작업이며 완료된 작업은 다시 실행하지 않는다")
    void shouldRecoverOnlyRunningTasks() throws Exception {
        Path database = temporaryDirectory.resolve("selection");
        UUID running = UUID.randomUUID();
        UUID initial = UUID.randomUUID();
        UUID finished = UUID.randomUUID();
        UUID delivered = UUID.randomUUID();
        try (PersistentTaskRepository repository = new PersistentTaskRepository(database)) {
            for (UUID taskId : List.of(running, initial, finished, delivered)) {
                repository.insert(taskId);
            }
            repository.save(new PollingTaskService.TaskStatus(initial, PollingTaskService.State.INIT,
                    PollingTaskService.DeliveryState.NOT_DELIVERED, null));
            repository.save(new PollingTaskService.TaskStatus(finished, PollingTaskService.State.FINISHED,
                    PollingTaskService.DeliveryState.NOT_DELIVERED, RESULT));
            repository.save(new PollingTaskService.TaskStatus(delivered, PollingTaskService.State.FINISHED,
                    PollingTaskService.DeliveryState.DELIVERED, RESULT));
        }
        AtomicInteger executions = new AtomicInteger();
        // 실패 Callback에서도 복구된 작업의 완료 결과는 DB에 남아야 한다.
        try (PollingRequestService requester = new PollingRequestService(Clock.systemUTC(), true);
             PersistentTaskRepository repository = new PersistentTaskRepository(database);
             PersistentTaskService restarted = new PersistentTaskService(repository,
                     requester.callbackEndpoint(), id -> {
                         assertEquals(running, id);
                         executions.incrementAndGet();
                         return RESULT;
                     })) {
            assertEquals(List.of(running), restarted.recoverRunningTasks());
            assertEquals(500, restarted.callbackAttempt(running).get(TIMEOUT_SECONDS, TimeUnit.SECONDS));
            assertAll(
                    () -> assertEquals(1, executions.get()),
                    () -> assertEquals(PollingTaskService.State.FINISHED, repository.find(running).state()),
                    () -> assertEquals(PollingTaskService.DeliveryState.NOT_DELIVERED,
                            repository.find(running).deliveryState()),
                    () -> assertEquals(RESULT, repository.find(running).result()),
                    () -> assertNull(restarted.callbackAttempt(initial)),
                    () -> assertNull(restarted.callbackAttempt(finished)),
                    () -> assertNull(restarted.callbackAttempt(delivered)),
                    () -> assertEquals(PollingTaskService.State.INIT, repository.find(initial).state()),
                    () -> assertEquals(PollingTaskService.DeliveryState.NOT_DELIVERED,
                            repository.find(finished).deliveryState()),
                    () -> assertEquals(PollingTaskService.DeliveryState.DELIVERED,
                            repository.find(delivered).deliveryState())
            );
            assertTrue(restarted.recoverRunningTasks().isEmpty());
        }
    }

    private static void await(CountDownLatch latch, String signal) throws InterruptedException {
        assertTrue(latch.await(TIMEOUT_SECONDS, TimeUnit.SECONDS), signal + " 대기 시간 초과");
    }
}

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.assertAll;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

public class PollingRecoveryTest {
    private static final long TIMEOUT_SECONDS = 5;
    private static final Instant START = Instant.parse("2026-12-13T00:00:00Z");
    private static final Clock CLOCK = Clock.fixed(START, ZoneOffset.UTC);
    private static final String RESULT = "요약 완료\n음성 파일: audio/task-a.wav";

    @Test
    @DisplayName("TC-002: Callback이 HTTP 500으로 실패하면 Polling으로 완료 상태와 결과를 복구한다")
    void shouldRecoverFinishedResultAfterCallbackFailure() throws Exception {
        CountDownLatch workStarted = new CountDownLatch(1);
        CountDownLatch resumeWork = new CountDownLatch(1);
        AtomicReference<PollingRequestService.Task> taskAtQuery = new AtomicReference<>();

        try (PollingRequestService requester = new PollingRequestService(CLOCK, true);
             PollingTaskService worker = new PollingTaskService(requester.callbackEndpoint(), () -> {
                 workStarted.countDown();
                 await(resumeWork, "작업 완료 허용");
                 return RESULT;
             }, id -> taskAtQuery.set(requester.task(id)))) {
            // Given: 요청은 끝났지만 작업은 아직 RUNNING이다.
            UUID taskId = requester.createTask();
            assertEquals(202, requester.requestTask(taskId, worker.taskEndpoint()));
            await(workStarted, "작업 시작");
            Instant dueAt = START.plusSeconds(30);
            assertAll(
                    () -> assertEquals(PollingRequestService.State.ACCEPTED, requester.task(taskId).state()),
                    () -> assertEquals(0, requester.task(taskId).retryCount()),
                    () -> assertEquals(dueAt, requester.task(taskId).nextPollAt()),
                    () -> assertEquals(PollingTaskService.State.RUNNING, worker.status(taskId).state()),
                    () -> assertEquals(PollingTaskService.DeliveryState.NOT_DELIVERED,
                            worker.status(taskId).deliveryState())
            );

            // When: 작업 완료 후 Callback을 보내지만 요청 서비스는 반영 전에 HTTP 500을 반환한다.
            resumeWork.countDown();
            assertEquals(500, worker.callbackAttempt(taskId).get(TIMEOUT_SECONDS, TimeUnit.SECONDS));
            assertAll(
                    () -> assertEquals(PollingRequestService.State.ACCEPTED, requester.task(taskId).state()),
                    () -> assertNull(requester.task(taskId).result()),
                    () -> assertEquals(PollingTaskService.State.FINISHED, worker.status(taskId).state()),
                    () -> assertEquals(PollingTaskService.DeliveryState.NOT_DELIVERED,
                            worker.status(taskId).deliveryState()),
                    () -> assertEquals(RESULT, worker.status(taskId).result())
            );

            // 기한 직전에는 조회하지 않고, 기한과 같은 시각에는 조회한다.
            assertTrue(requester.poll(dueAt.minusNanos(1), worker.taskEndpoint()).isEmpty());
            assertNull(taskAtQuery.get(), "기한 전에는 HTTP 상태 조회가 없어야 한다");
            assertEquals(0, requester.task(taskId).retryCount());
            Map<UUID, PollingTaskService.TaskStatus> responses = requester.poll(dueAt, worker.taskEndpoint());

            // Then: 작업 식별자로 조회하며, 조회 요청 이전에 재시도 정보를 갱신한다.
            assertEquals(1, responses.size());
            PollingTaskService.TaskStatus response = responses.get(taskId);
            PollingRequestService.Task observed = taskAtQuery.get();
            assertAll(
                    () -> assertEquals(taskId, observed.taskId()),
                    () -> assertEquals(PollingRequestService.State.ACCEPTED, observed.state()),
                    () -> assertEquals(1, observed.retryCount()),
                    () -> assertEquals(dueAt.plusSeconds(30), observed.nextPollAt()),
                    () -> assertEquals(taskId, response.taskId()),
                    () -> assertEquals(PollingTaskService.State.FINISHED, response.state()),
                    () -> assertEquals(RESULT, response.result()),
                    () -> assertEquals(PollingRequestService.State.FINISHED, requester.task(taskId).state()),
                    () -> assertEquals(RESULT, requester.task(taskId).result()),
                    () -> assertEquals(1, requester.task(taskId).retryCount()),
                    () -> assertEquals(dueAt.plusSeconds(30), requester.task(taskId).nextPollAt()),
                    () -> assertEquals(PollingTaskService.DeliveryState.NOT_DELIVERED,
                            worker.status(taskId).deliveryState(), "Polling은 Callback 전달 성공이 아니다")
            );

            // FINISHED 작업은 다음 Polling에서 다시 조회하지 않는다.
            taskAtQuery.set(null);
            assertTrue(requester.poll(dueAt.plusSeconds(30), worker.taskEndpoint()).isEmpty());
            assertNull(taskAtQuery.get());
            assertEquals(1, requester.task(taskId).retryCount());
        } finally {
            resumeWork.countDown();
        }
    }

    @ParameterizedTest(name = "{0}")
    @MethodSource("pollingConditions")
    @DisplayName("TC-002: 상태, 조회 기한, 재시도 횟수의 Polling 선정 조건을 확인한다")
    void shouldSelectOnlyEligibleTasks(String description, PollingRequestService.State state,
                                      Instant nextPollAt, int retryCount, boolean expected) {
        PollingRequestService.Task task = new PollingRequestService.Task(
                UUID.randomUUID(), state, retryCount, nextPollAt, null);
        assertEquals(expected, task.eligibleAt(START));
    }

    static Stream<Arguments> pollingConditions() {
        return Stream.of(
                Arguments.of("ACCEPTED, 기한 이전, 0회: 대상", PollingRequestService.State.ACCEPTED,
                        START.minusNanos(1), 0, true),
                Arguments.of("ACCEPTED, 기한 일치, 0회: 대상", PollingRequestService.State.ACCEPTED,
                        START, 0, true),
                Arguments.of("ACCEPTED, 기한 이후: 제외", PollingRequestService.State.ACCEPTED,
                        START.plusNanos(1), 0, false),
                Arguments.of("ACCEPTED, 기한 일치, 9회: 대상", PollingRequestService.State.ACCEPTED,
                        START, 9, true),
                Arguments.of("ACCEPTED, 기한 일치, 10회: 제외", PollingRequestService.State.ACCEPTED,
                        START, 10, false),
                Arguments.of("ACCEPTED, 기한 일치, 11회: 제외", PollingRequestService.State.ACCEPTED,
                        START, 11, false),
                Arguments.of("INIT: 제외", PollingRequestService.State.INIT, START, 0, false),
                Arguments.of("FINISHED: 제외", PollingRequestService.State.FINISHED, START, 0, false)
        );
    }

    @Test
    @DisplayName("TC-002: RUNNING 응답은 완료로 반영하지 않으며 Polling 10회 이후 조회를 중단한다")
    void shouldStopPollingAfterTenAttempts() throws Exception {
        CountDownLatch resumeWork = new CountDownLatch(1);
        CountDownLatch workStarted = new CountDownLatch(1);
        AtomicInteger queries = new AtomicInteger();
        try (PollingRequestService requester = new PollingRequestService(CLOCK, true);
             PollingTaskService worker = new PollingTaskService(requester.callbackEndpoint(), () -> {
                 workStarted.countDown();
                 await(resumeWork, "작업 완료 허용");
                 return RESULT;
             }, id -> queries.incrementAndGet())) {
            UUID taskId = requester.createTask();
            assertEquals(202, requester.requestTask(taskId, worker.taskEndpoint()));
            await(workStarted, "작업 시작");
            for (int attempt = 1; attempt <= 10; attempt++) {
                Instant pollAt = START.plusSeconds(30L * attempt);
                PollingTaskService.TaskStatus status = requester.poll(pollAt, worker.taskEndpoint()).get(taskId);
                assertEquals(PollingTaskService.State.RUNNING, status.state());
                assertEquals(PollingRequestService.State.ACCEPTED, requester.task(taskId).state());
                assertNull(requester.task(taskId).result());
                assertEquals(attempt, requester.task(taskId).retryCount());
                assertEquals(pollAt.plusSeconds(30), requester.task(taskId).nextPollAt());
            }
            assertTrue(requester.poll(START.plusSeconds(330), worker.taskEndpoint()).isEmpty());
            assertEquals(10, queries.get(), "11번째 HTTP 조회는 없어야 한다");
            assertEquals(10, requester.task(taskId).retryCount());

            resumeWork.countDown();
            assertEquals(500, worker.callbackAttempt(taskId).get(TIMEOUT_SECONDS, TimeUnit.SECONDS));
        } finally {
            resumeWork.countDown();
        }
    }

    @Test
    @DisplayName("TC-002: 여러 작업의 완료 결과를 식별자별로 조회하고 반영한다")
    void shouldRecoverEachTasksOwnResult() throws Exception {
        AtomicInteger sequence = new AtomicInteger();
        try (PollingRequestService requester = new PollingRequestService(CLOCK, true);
             PollingTaskService worker = new PollingTaskService(requester.callbackEndpoint(),
                     () -> "작업 결과 " + sequence.incrementAndGet())) {
            UUID first = requester.createTask();
            UUID second = requester.createTask();
            requester.requestTask(first, worker.taskEndpoint());
            requester.requestTask(second, worker.taskEndpoint());
            assertEquals(500, worker.callbackAttempt(first).get(TIMEOUT_SECONDS, TimeUnit.SECONDS));
            assertEquals(500, worker.callbackAttempt(second).get(TIMEOUT_SECONDS, TimeUnit.SECONDS));

            Map<UUID, PollingTaskService.TaskStatus> responses = requester.poll(
                    START.plusSeconds(30), worker.taskEndpoint());
            assertEquals(2, responses.size());
            assertAll(
                    () -> assertEquals("작업 결과 1", responses.get(first).result()),
                    () -> assertEquals("작업 결과 2", responses.get(second).result()),
                    () -> assertEquals("작업 결과 1", requester.task(first).result()),
                    () -> assertEquals("작업 결과 2", requester.task(second).result()),
                    () -> assertEquals(PollingRequestService.State.FINISHED, requester.task(first).state()),
                    () -> assertEquals(PollingRequestService.State.FINISHED, requester.task(second).state())
            );
        }
    }

    @Test
    @DisplayName("TC-002: 정상 Callback도 동일한 반영 로직으로 결과를 저장하고 HTTP 202를 반환한다")
    void shouldApplySuccessfulCallbackWithoutPolling() throws Exception {
        try (PollingRequestService requester = new PollingRequestService(CLOCK, false);
             PollingTaskService worker = new PollingTaskService(requester.callbackEndpoint(), () -> RESULT)) {
            UUID taskId = requester.createTask();
            assertEquals(202, requester.requestTask(taskId, worker.taskEndpoint()));
            assertEquals(202, worker.callbackAttempt(taskId).get(TIMEOUT_SECONDS, TimeUnit.SECONDS));
            assertAll(
                    () -> assertEquals(PollingRequestService.State.FINISHED, requester.task(taskId).state()),
                    () -> assertEquals(RESULT, requester.task(taskId).result()),
                    () -> assertEquals(0, requester.task(taskId).retryCount()),
                    () -> assertEquals(PollingTaskService.State.FINISHED, worker.status(taskId).state()),
                    () -> assertEquals(PollingTaskService.DeliveryState.DELIVERED,
                            worker.status(taskId).deliveryState())
            );
            assertTrue(requester.poll(START.plusSeconds(30), worker.taskEndpoint()).isEmpty());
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

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicReference;

/** TC-002: Callback과 Polling이 공통 상태 반영 로직을 사용하도록 구성한 인메모리 기반 요청 서비스. */
public final class PollingRequestService implements AutoCloseable {
    public enum State { INIT, ACCEPTED, FINISHED }
    public static final Duration POLL_INTERVAL = Duration.ofSeconds(30);
    public static final int MAX_RETRIES = 10;

    public record Task(UUID taskId, State state, int retryCount, Instant nextPollAt, String result) {
        public boolean eligibleAt(Instant pollStartedAt) {
            return state == State.ACCEPTED && !nextPollAt.isAfter(pollStartedAt)
                    && retryCount < MAX_RETRIES;
        }
    }

    private final Map<UUID, Task> tasks = new ConcurrentHashMap<>();
    private final HttpClient client = HttpClient.newHttpClient();
    private final HttpServer server;
    private final ExecutorService callbacks = Executors.newSingleThreadExecutor();
    private final Clock clock;
    private final boolean failCallback;

    /** failCallback이 true이면 작업 상태를 반영하기 전에 HTTP 500 응답을 반환한다. */
    public PollingRequestService(Clock clock, boolean failCallback) throws IOException {
        this.clock = clock;
        this.failCallback = failCallback;
        server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext("/callback", this::receiveCallback);
        server.setExecutor(callbacks);
        server.start();
    }

    public URI callbackEndpoint() {
        return URI.create("http://127.0.0.1:" + server.getAddress().getPort() + "/callback");
    }

    public UUID createTask() {
        UUID taskId = UUID.randomUUID();
        tasks.put(taskId, new Task(taskId, State.INIT, 0, clock.instant().plus(POLL_INTERVAL), null));
        return taskId;
    }

    public Task task(UUID taskId) {
        return tasks.get(taskId);
    }

    public int requestTask(UUID taskId, URI taskEndpoint) throws IOException, InterruptedException {
        if (task(taskId).state() != State.INIT) {
            throw new IllegalStateException("INIT 상태의 작업만 요청할 수 있다");
        }
        HttpRequest request = HttpRequest.newBuilder(taskEndpoint)
                .timeout(Duration.ofSeconds(10))
                .POST(HttpRequest.BodyPublishers.ofString(taskId.toString())).build();
        int status = client.send(request, HttpResponse.BodyHandlers.discarding()).statusCode();
        if (status != 202) {
            throw new IOException("작업 접수 실패: HTTP " + status);
        }
        Instant nextPollAt = clock.instant().plus(POLL_INTERVAL);
        tasks.computeIfPresent(taskId, (id, task) -> task.state() == State.INIT
                ? new Task(id, State.ACCEPTED, 0, nextPollAt, null) : task);
        return status;
    }

    /** 스케줄러의 한 번의 실행에 해당한다. 시작 시간을 인자로 받아 시간 경계를 검증한다. */
    public Map<UUID, PollingTaskService.TaskStatus> poll(Instant pollStartedAt, URI taskEndpoint)
            throws IOException, InterruptedException {
        Map<UUID, PollingTaskService.TaskStatus> responses = new LinkedHashMap<>();
        for (UUID taskId : tasks.keySet()) {
            AtomicReference<Task> claimed = new AtomicReference<>();
            // 대상 선정과 재시도 정보 갱신을 원자적으로 수행한 뒤 HTTP 조회를 시작한다.
            tasks.computeIfPresent(taskId, (id, task) -> {
                if (!task.eligibleAt(pollStartedAt)) {
                    return task;
                }
                Task updated = new Task(id, task.state(), task.retryCount() + 1,
                        pollStartedAt.plus(POLL_INTERVAL), task.result());
                claimed.set(updated);
                return updated;
            });
            if (claimed.get() == null) {
                continue;
            }
            HttpRequest request = HttpRequest.newBuilder(URI.create(taskEndpoint + "/" + taskId))
                    .timeout(Duration.ofSeconds(10)).GET().build();
            HttpResponse<String> response = client.send(request,
                    HttpResponse.BodyHandlers.ofString(StandardCharsets.UTF_8));
            if (response.statusCode() != 200) {
                throw new IOException("작업 조회 실패: HTTP " + response.statusCode());
            }
            PollingTaskService.TaskStatus status = PollingTaskService.TaskStatus.decode(response.body());
            if (!taskId.equals(status.taskId())) {
                throw new IOException("조회한 작업 식별자와 응답의 식별자가 다르다");
            }
            applyResult(status);
            responses.put(taskId, status);
        }
        return responses;
    }

    private void receiveCallback(HttpExchange exchange) throws IOException {
        try (exchange) {
            if (!exchange.getRequestMethod().equals("POST")) {
                exchange.sendResponseHeaders(405, -1);
                return;
            }
            PollingTaskService.TaskStatus status = PollingTaskService.TaskStatus.decode(
                    new String(exchange.getRequestBody().readAllBytes(), StandardCharsets.UTF_8));
            if (failCallback) {
                exchange.sendResponseHeaders(500, -1);
                return;
            }
            if (!tasks.containsKey(status.taskId())) {
                exchange.sendResponseHeaders(404, -1);
                return;
            }
            applyResult(status);
            exchange.sendResponseHeaders(202, -1);
        }
    }

    // Callback과 Polling 모두 이 상태 반영 로직을 사용한다.
    private void applyResult(PollingTaskService.TaskStatus status) {
        if (status.state() == PollingTaskService.State.FINISHED) {
            tasks.computeIfPresent(status.taskId(), (id, task) -> new Task(id, State.FINISHED,
                    task.retryCount(), task.nextPollAt(), status.result()));
        }
    }

    @Override
    public void close() {
        server.stop(0);
        callbacks.shutdownNow();
    }
}

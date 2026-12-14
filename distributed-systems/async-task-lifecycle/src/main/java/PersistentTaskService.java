import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.sql.SQLException;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

/** TC-003: 영속화된 RUNNING 작업을 다시 실행하고 Callback 성공 이후 전달 상태를 저장한다. */
public final class PersistentTaskService implements AutoCloseable {
    @FunctionalInterface
    public interface Work {
        String execute(UUID taskId) throws Exception;
    }

    private final PersistentTaskRepository repository;
    private final URI callbackEndpoint;
    private final Work work;
    private final HttpClient client = HttpClient.newHttpClient();
    private final HttpServer server;
    private final ExecutorService requests = Executors.newSingleThreadExecutor();
    private final ExecutorService worker = Executors.newSingleThreadExecutor();
    private final Map<UUID, CompletableFuture<Integer>> attempts = new ConcurrentHashMap<>();

    public PersistentTaskService(PersistentTaskRepository repository, URI callbackEndpoint, Work work)
            throws IOException {
        this.repository = repository;
        this.callbackEndpoint = callbackEndpoint;
        this.work = work;
        server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext("/tasks", this::receiveTask);
        server.setExecutor(requests);
        server.start();
    }

    public URI taskEndpoint() {
        return URI.create("http://127.0.0.1:" + server.getAddress().getPort() + "/tasks");
    }

    public CompletableFuture<Integer> callbackAttempt(UUID taskId) {
        return attempts.get(taskId);
    }

    /** 재시작 후 초기화 단계에서 호출하며, 실제 복구 대상으로 조회한 식별자를 반환한다. */
    public List<UUID> recoverRunningTasks() throws SQLException {
        List<UUID> recovered = repository.findRunning().stream()
                .map(PollingTaskService.TaskStatus::taskId).toList();
        recovered.forEach(this::schedule);
        return recovered;
    }

    private void receiveTask(HttpExchange exchange) throws IOException {
        try (exchange) {
            if (!exchange.getRequestMethod().equals("POST")
                    || !exchange.getRequestURI().getPath().equals("/tasks")) {
                exchange.sendResponseHeaders(405, -1);
                return;
            }
            UUID taskId = UUID.fromString(new String(exchange.getRequestBody().readAllBytes(),
                    StandardCharsets.UTF_8));
            try {
                // 접수 응답과 실행 등록 이전에 DB에 커밋한다.
                repository.insert(taskId);
                schedule(taskId);
                exchange.sendResponseHeaders(202, -1);
            } catch (SQLException exception) {
                exchange.sendResponseHeaders(500, -1);
            }
        }
    }

    private void schedule(UUID taskId) {
        CompletableFuture<Integer> attempt = new CompletableFuture<>();
        if (attempts.putIfAbsent(taskId, attempt) == null) {
            worker.execute(() -> execute(taskId, attempt));
        }
    }

    private void execute(UUID taskId, CompletableFuture<Integer> attempt) {
        try {
            String result = work.execute(taskId);
            var finished = new PollingTaskService.TaskStatus(taskId, PollingTaskService.State.FINISHED,
                    PollingTaskService.DeliveryState.NOT_DELIVERED, result);
            repository.save(finished);
            HttpRequest callback = HttpRequest.newBuilder(callbackEndpoint)
                    .timeout(Duration.ofSeconds(10))
                    .POST(HttpRequest.BodyPublishers.ofString(finished.encode())).build();
            int status = client.send(callback, HttpResponse.BodyHandlers.discarding()).statusCode();
            if (status == 202) {
                repository.save(new PollingTaskService.TaskStatus(taskId, PollingTaskService.State.FINISHED,
                        PollingTaskService.DeliveryState.DELIVERED, result));
            }
            attempt.complete(status);
        } catch (Exception exception) {
            if (exception instanceof InterruptedException) {
                Thread.currentThread().interrupt();
            }
            // 중단 시 완료 상태를 저장하지 않고 다음 기동의 복구 대상으로 남긴다.
            attempt.completeExceptionally(exception);
        }
    }

    @Override
    public void close() throws InterruptedException {
        server.stop(0);
        requests.shutdownNow();
        worker.shutdownNow();
        // 이전 실행 스레드가 DB를 다시 갱신할 수 없도록 종료를 확인한다.
        boolean requestsStopped = requests.awaitTermination(5, TimeUnit.SECONDS);
        boolean workerStopped = worker.awaitTermination(5, TimeUnit.SECONDS);
        if (!requestsStopped || !workerStopped) {
            throw new IllegalStateException("작업 서비스 스레드가 종료되지 않았다");
        }
    }
}

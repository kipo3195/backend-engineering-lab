import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.Base64;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.function.Consumer;
import java.util.function.Supplier;

/** TC-002: 작업 완료 여부와 Callback 전달 여부를 각각 관리한다. */
public final class PollingTaskService implements AutoCloseable {
    public enum State { INIT, RUNNING, FINISHED }
    public enum DeliveryState { NOT_DELIVERED, DELIVERED }

    public record TaskStatus(UUID taskId, State state, DeliveryState deliveryState, String result) {
        // 외부 JSON 라이브러리 없이 상태와 임의의 UTF-8 결과를 HTTP로 전달하는 Lab용 포맷.
        String encode() {
            String encodedResult = result == null ? "-" : Base64.getEncoder()
                    .encodeToString(result.getBytes(StandardCharsets.UTF_8));
            return taskId + "\n" + state + "\n" + deliveryState + "\n" + encodedResult;
        }

        static TaskStatus decode(String body) {
            String[] fields = body.split("\n", -1);
            if (fields.length != 4) {
                throw new IllegalArgumentException("잘못된 작업 상태 응답");
            }
            String result = fields[3].equals("-") ? null : new String(
                    Base64.getDecoder().decode(fields[3]), StandardCharsets.UTF_8);
            return new TaskStatus(UUID.fromString(fields[0]), State.valueOf(fields[1]),
                    DeliveryState.valueOf(fields[2]), result);
        }
    }

    private final Map<UUID, TaskStatus> tasks = new ConcurrentHashMap<>();
    private final Map<UUID, CompletableFuture<Integer>> callbackAttempts = new ConcurrentHashMap<>();
    private final HttpClient client = HttpClient.newHttpClient();
    private final HttpServer server;
    private final ExecutorService requests = Executors.newSingleThreadExecutor();
    private final ExecutorService worker = Executors.newSingleThreadExecutor();
    private final URI callbackEndpoint;
    private final Supplier<String> work;
    private final Consumer<UUID> beforeStatusQuery;

    public PollingTaskService(URI callbackEndpoint, Supplier<String> work) throws IOException {
        this(callbackEndpoint, work, taskId -> { });
    }

    // HTTP 조회 시점의 요청 서비스 메타데이터를 검증하기 위한 관찰 지점.
    PollingTaskService(URI callbackEndpoint, Supplier<String> work, Consumer<UUID> beforeStatusQuery)
            throws IOException {
        this.callbackEndpoint = callbackEndpoint;
        this.work = work;
        this.beforeStatusQuery = beforeStatusQuery;
        server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext("/tasks", this::handle);
        server.setExecutor(requests);
        server.start();
    }

    public URI taskEndpoint() {
        return URI.create("http://127.0.0.1:" + server.getAddress().getPort() + "/tasks");
    }

    public TaskStatus status(UUID taskId) {
        return tasks.get(taskId);
    }

    /** Callback의 HTTP 응답을 기다리며 비동기 작업의 예외도 호출자에게 전달한다. */
    public CompletableFuture<Integer> callbackAttempt(UUID taskId) {
        return callbackAttempts.get(taskId);
    }

    private void handle(HttpExchange exchange) throws IOException {
        try (exchange) {
            String path = exchange.getRequestURI().getPath();
            if (exchange.getRequestMethod().equals("POST") && path.equals("/tasks")) {
                UUID taskId = UUID.fromString(new String(exchange.getRequestBody().readAllBytes(),
                        StandardCharsets.UTF_8));
                TaskStatus initial = new TaskStatus(taskId, State.INIT, DeliveryState.NOT_DELIVERED, null);
                if (tasks.putIfAbsent(taskId, initial) != null) {
                    exchange.sendResponseHeaders(409, -1);
                    return;
                }
                CompletableFuture<Integer> attempt = new CompletableFuture<>();
                callbackAttempts.put(taskId, attempt);
                worker.execute(() -> execute(taskId, attempt));
                exchange.sendResponseHeaders(202, -1);
            } else if (exchange.getRequestMethod().equals("GET") && path.startsWith("/tasks/")) {
                UUID taskId = UUID.fromString(path.substring("/tasks/".length()));
                beforeStatusQuery.accept(taskId);
                TaskStatus status = tasks.get(taskId);
                if (status == null) {
                    exchange.sendResponseHeaders(404, -1);
                    return;
                }
                byte[] body = status.encode().getBytes(StandardCharsets.UTF_8);
                exchange.getResponseHeaders().set("Content-Type", "text/plain; charset=UTF-8");
                exchange.sendResponseHeaders(200, body.length);
                exchange.getResponseBody().write(body);
            } else {
                exchange.sendResponseHeaders(405, -1);
            }
        }
    }

    private void execute(UUID taskId, CompletableFuture<Integer> attempt) {
        try {
            tasks.put(taskId, new TaskStatus(taskId, State.RUNNING, DeliveryState.NOT_DELIVERED, null));
            String result = work.get();
            TaskStatus finished = new TaskStatus(taskId, State.FINISHED, DeliveryState.NOT_DELIVERED, result);
            tasks.put(taskId, finished);
            HttpRequest callback = HttpRequest.newBuilder(callbackEndpoint)
                    .timeout(Duration.ofSeconds(10))
                    .POST(HttpRequest.BodyPublishers.ofString(finished.encode()))
                    .build();
            int status = client.send(callback, HttpResponse.BodyHandlers.discarding()).statusCode();
            if (status == 202) {
                tasks.put(taskId, new TaskStatus(taskId, State.FINISHED, DeliveryState.DELIVERED, result));
            }
            // HTTP 500 응답도 확인할 수 있도록 하고, 작업 실행 상태는 FINISHED로 유지한다.
            attempt.complete(status);
        } catch (Throwable failure) {
            if (failure instanceof InterruptedException) {
                Thread.currentThread().interrupt();
            }
            attempt.completeExceptionally(failure);
        }
    }

    @Override
    public void close() {
        server.stop(0);
        requests.shutdownNow();
        worker.shutdownNow();
    }
}

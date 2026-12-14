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
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;

/** TC-001의 작업 서비스: HTTP 요청 처리와 작업 실행에 서로 다른 Executor를 사용한다. */
public final class TaskService implements AutoCloseable {
    public enum State { INIT, RUNNING, DELIVERED }

    private final Map<UUID, State> states = new ConcurrentHashMap<>();
    private final Map<UUID, CompletableFuture<Void>> deliveries = new ConcurrentHashMap<>();
    private final HttpClient client = HttpClient.newHttpClient();
    private final HttpServer server;
    private final ExecutorService requests = Executors.newSingleThreadExecutor();
    private final ExecutorService worker = Executors.newSingleThreadExecutor();
    private final URI callbackEndpoint;
    private final Runnable work;

    public TaskService(URI callbackEndpoint, Runnable work) throws IOException {
        this.callbackEndpoint = callbackEndpoint;
        this.work = work;
        server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext("/tasks", this::accept);
        server.setExecutor(requests);
        server.start();
    }

    public URI taskEndpoint() {
        return URI.create("http://127.0.0.1:" + server.getAddress().getPort() + "/tasks");
    }

    public State state(UUID taskId) {
        return states.get(taskId);
    }

    public CompletableFuture<Void> delivery(UUID taskId) {
        return deliveries.get(taskId);
    }

    private void accept(HttpExchange exchange) throws IOException {
        try (exchange) {
            if (!exchange.getRequestMethod().equals("POST")) {
                exchange.sendResponseHeaders(405, -1);
                return;
            }
            UUID taskId = UUID.fromString(new String(exchange.getRequestBody().readAllBytes(),
                    StandardCharsets.UTF_8));
            if (states.putIfAbsent(taskId, State.INIT) != null) {
                exchange.sendResponseHeaders(409, -1);
                return;
            }
            CompletableFuture<Void> delivery = new CompletableFuture<>();
            deliveries.put(taskId, delivery);
            worker.execute(() -> execute(taskId, delivery));
            exchange.sendResponseHeaders(202, -1);
        }
    }

    private void execute(UUID taskId, CompletableFuture<Void> delivery) {
        try {
            states.put(taskId, State.RUNNING);
            work.run();
            HttpRequest callback = HttpRequest.newBuilder(callbackEndpoint)
                    .timeout(Duration.ofSeconds(10))
                    .POST(HttpRequest.BodyPublishers.ofString(taskId.toString()))
                    .build();
            int status = client.send(callback, HttpResponse.BodyHandlers.discarding()).statusCode();
            if (status != 202) {
                throw new IOException("Callback 전달 실패: HTTP " + status);
            }
            states.put(taskId, State.DELIVERED);
            delivery.complete(null);
        } catch (Throwable failure) {
            if (failure instanceof InterruptedException) {
                Thread.currentThread().interrupt();
            }
            // 비동기 작업의 예외를 검증 스레드에서 관찰할 수 있도록 전달한다.
            delivery.completeExceptionally(failure);
        }
    }

    @Override
    public void close() {
        server.stop(0);
        requests.shutdownNow();
        worker.shutdownNow();
    }
}

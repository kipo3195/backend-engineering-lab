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
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;

/** TC-001의 요청 서비스: 작업 상태를 메모리에 보관하고 별도 HTTP 요청으로 결과를 받는다. */
public final class RequestService implements AutoCloseable {
    public enum State { INIT, ACCEPTED, FINISHED }

    private final Map<UUID, State> states = new ConcurrentHashMap<>();
    private final HttpClient client = HttpClient.newHttpClient();
    private final HttpServer server;
    private final ExecutorService callbacks = Executors.newSingleThreadExecutor();
    private final Runnable beforeCallbackResponse;

    public RequestService() throws IOException {
        this(() -> { });
    }

    // Callback 상태 반영과 성공 응답 사이를 검증하기 위한 실행 지점.
    RequestService(Runnable beforeCallbackResponse) throws IOException {
        this.beforeCallbackResponse = beforeCallbackResponse;
        server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        // callback 요청이 오면 this::receiveCallback 메서드가 실행되도록 설정한다.
        server.createContext("/callback", this::receiveCallback);
        server.setExecutor(callbacks);
        server.start();
    }

    public UUID createTask() {
        UUID taskId = UUID.randomUUID();
        states.put(taskId, State.INIT);
        return taskId;
    }

    public int requestTask(UUID taskId, URI taskEndpoint) throws IOException, InterruptedException {
        if (state(taskId) != State.INIT) {
            throw new IllegalStateException("INIT 상태의 작업만 요청할 수 있다");
        }
        HttpRequest request = HttpRequest.newBuilder(taskEndpoint)
                .timeout(Duration.ofSeconds(10))
                .POST(HttpRequest.BodyPublishers.ofString(taskId.toString()))
                .build();
        int status = client.send(request, HttpResponse.BodyHandlers.discarding()).statusCode();
        if (status != 202) {
            throw new IOException("작업 접수 실패: HTTP " + status);
        }
        // 빠른 Callback이 먼저 도착한 경우에도 FINISHED를 ACCEPTED로 되돌리지 않는다.
        states.replace(taskId, State.INIT, State.ACCEPTED);
        return status;
    }

    public State state(UUID taskId) {
        return states.get(taskId);
    }

    public URI callbackEndpoint() {
        return URI.create("http://127.0.0.1:" + server.getAddress().getPort() + "/callback");
    }

    private void receiveCallback(HttpExchange exchange) throws IOException {
        try (exchange) {
            if (!exchange.getRequestMethod().equals("POST")) {
                exchange.sendResponseHeaders(405, -1);
                return;
            }
            UUID taskId = UUID.fromString(new String(exchange.getRequestBody().readAllBytes(),
                    StandardCharsets.UTF_8));
            if (states.computeIfPresent(taskId, (id, state) -> State.FINISHED) == null) {
                exchange.sendResponseHeaders(404, -1);
                return;
            }
            beforeCallbackResponse.run();
            exchange.sendResponseHeaders(200, -1);
        }
    }

    @Override
    public void close() {
        server.stop(0);
        callbacks.shutdownNow();
    }
}

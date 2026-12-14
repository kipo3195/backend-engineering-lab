import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * MS-001: gradle measurement --tests Measurement001Test
 * 요청 스레드와 작업 스레드를 양쪽 모두 2개로 고정한다.
 * HTTP 응답은 동기 200(작업 완료), 비동기 202(등록 완료)이다.
 * Callback/Polling/DB 비용을 제외하여 요청과 작업 실행의 분리 효과를 측정한다.
 */
@Tag("measurement")
public class Measurement001Test {
    private static final int REQUESTS = 100;
    private static final int THREADS = 2;
    private static final int WORK_MILLIS = 200;
    private static final int ROUNDS = 3;
    private static final int TIMEOUT_SECONDS = 60;

    private enum Mode { SYNCHRONOUS, ASYNCHRONOUS }

    private record Measurement(double responsesMillis, double completionMillis, int peakQueue) { }

    @Test
    @DisplayName("MS-001: 동기/비동기 HTTP 응답 시간, 전체 작업 완료 시간, 대기열 누적을 측정한다")
    void measureRequestAndTaskCompletion() throws Exception {
        System.out.printf("MS-001: requestThreads=%d, workerThreads=%d, workMillis=%d, requests=%d%n",
                THREADS, THREADS, WORK_MILLIS, REQUESTS);
        System.out.printf("Environment: Java %s, %s %s, %s, processors=%d%n",
                System.getProperty("java.version"), System.getProperty("os.name"),
                System.getProperty("os.version"), System.getProperty("os.arch"),
                Runtime.getRuntime().availableProcessors());
        // 각 방식의 전체 경로를 동일한 100건으로 워밍업한다. 결과에는 포함하지 않는다.
        measure(Mode.SYNCHRONOUS);
        measure(Mode.ASYNCHRONOUS);
        System.out.println("round,mode,responses_ms,completion_ms,peak_queue");
        List<Measurement> synchronous = new ArrayList<>();
        List<Measurement> asynchronous = new ArrayList<>();
        for (int round = 1; round <= ROUNDS; round++) {
            Mode[] order = round % 2 == 1
                    ? new Mode[]{Mode.SYNCHRONOUS, Mode.ASYNCHRONOUS}
                    : new Mode[]{Mode.ASYNCHRONOUS, Mode.SYNCHRONOUS};
            for (Mode mode : order) {
                Measurement result = measure(mode);
                (mode == Mode.SYNCHRONOUS ? synchronous : asynchronous).add(result);
                print(Integer.toString(round), mode, result);
            }
        }
        print("summary", Mode.SYNCHRONOUS, mean(synchronous));
        print("summary", Mode.ASYNCHRONOUS, mean(asynchronous));
        // 성능 우열이나 특정 시간/대기열 크기는 환경에 따라 달라져 assertion으로 고정하지 않는다.
    }

    private static Measurement measure(Mode mode) throws Exception {
        try (MeasurementService service = new MeasurementService(mode)) {
            ExecutorService clientExecutor = Executors.newFixedThreadPool(4);
            try {
                HttpClient client = HttpClient.newBuilder().executor(clientExecutor)
                        .version(HttpClient.Version.HTTP_1_1)
                        .connectTimeout(Duration.ofSeconds(TIMEOUT_SECONDS)).build();
                HttpRequest request = HttpRequest.newBuilder(service.endpoint())
                        .timeout(Duration.ofSeconds(TIMEOUT_SECONDS))
                        .POST(HttpRequest.BodyPublishers.noBody()).build();
                List<CompletableFuture<HttpResponse<Void>>> responses = new ArrayList<>();
                long started = System.nanoTime();
                // 클라이언트에서 완료를 기다리지 않고 100건을 제출하여 서버의 요청 스레드 2개에 부하를 준다.
                for (int i = 0; i < REQUESTS; i++) {
                    responses.add(client.sendAsync(request, HttpResponse.BodyHandlers.discarding()));
                }
                CompletableFuture<Long> responsesFinished = CompletableFuture
                        .allOf(responses.toArray(CompletableFuture[]::new))
                        .thenApply(ignored -> System.nanoTime());
                long responsesAt = responsesFinished.get(TIMEOUT_SECONDS, TimeUnit.SECONDS);
                for (CompletableFuture<HttpResponse<Void>> response : responses) {
                    assertEquals(mode == Mode.SYNCHRONOUS ? 200 : 202, response.join().statusCode());
                }
                // 전체 HTTP 응답 이후에는 등록이 완료되어 있다. Future.get으로 비동기 작업 예외도 확인한다.
                assertEquals(REQUESTS, service.tasks.size());
                for (Future<?> task : service.tasks) {
                    task.get(TIMEOUT_SECONDS, TimeUnit.SECONDS);
                }
                assertEquals(REQUESTS, service.completed.get());
                assertTrue(service.workers.getQueue().isEmpty());
                long completedAt = service.completedAt.get();
                assertTrue(responsesAt >= started && completedAt >= started);
                return new Measurement((responsesAt - started) / 1_000_000.0,
                        (completedAt - started) / 1_000_000.0, service.queue.peak.get());
            } finally {
                shutdown(clientExecutor);
            }
        }
    }

    private static Measurement mean(List<Measurement> results) {
        return new Measurement(results.stream().mapToDouble(Measurement::responsesMillis).average().orElseThrow(),
                results.stream().mapToDouble(Measurement::completionMillis).average().orElseThrow(),
                results.stream().mapToInt(Measurement::peakQueue).max().orElseThrow());
    }

    private static void print(String round, Mode mode, Measurement result) {
        System.out.printf(Locale.ROOT, "%s,%s,%.3f,%.3f,%d%n", round, mode,
                result.responsesMillis, result.completionMillis, result.peakQueue);
    }

    /** enqueue 직후 크기를 관측한다. 주기적 샘플링은 사용하지 않는다. */
    private static final class MeasuredQueue extends LinkedBlockingQueue<Runnable> {
        private final AtomicInteger peak = new AtomicInteger();

        @Override
        public boolean offer(Runnable task) {
            boolean accepted = super.offer(task);
            if (accepted) {
                peak.accumulateAndGet(size(), Math::max);
            }
            return accepted;
        }
    }

    private static final class MeasurementService implements AutoCloseable {
        private final MeasuredQueue queue = new MeasuredQueue();
        private final ThreadPoolExecutor workers = new ThreadPoolExecutor(THREADS, THREADS,
                0, TimeUnit.MILLISECONDS, queue);
        private final ExecutorService requests = Executors.newFixedThreadPool(THREADS);
        private final List<Future<?>> tasks = new java.util.concurrent.CopyOnWriteArrayList<>();
        private final AtomicInteger completed = new AtomicInteger();
        private final AtomicLong completedAt = new AtomicLong();
        private final HttpServer server;
        private final Mode mode;

        private MeasurementService(Mode mode) throws IOException {
            this.mode = mode;
            server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), REQUESTS);
            server.createContext("/tasks", this::accept);
            server.setExecutor(requests);
            server.start();
        }

        private URI endpoint() {
            return URI.create("http://127.0.0.1:" + server.getAddress().getPort() + "/tasks");
        }

        private void accept(HttpExchange exchange) throws IOException {
            try (exchange) {
                exchange.getRequestBody().readAllBytes();
                Future<?> task = workers.submit(() -> {
                    Thread.sleep(WORK_MILLIS);
                    // Future를 회수하는 시각과 별개로 실제 작업 종료 시각을 기록한다.
                    completedAt.accumulateAndGet(System.nanoTime(), Math::max);
                    completed.incrementAndGet();
                    return null;
                });
                tasks.add(task);
                if (mode == Mode.SYNCHRONOUS) {
                    try {
                        task.get(TIMEOUT_SECONDS, TimeUnit.SECONDS);
                    } catch (Exception failure) {
                        if (failure instanceof InterruptedException) {
                            Thread.currentThread().interrupt();
                        }
                        exchange.sendResponseHeaders(500, -1);
                        return;
                    }
                }
                exchange.sendResponseHeaders(mode == Mode.SYNCHRONOUS ? 200 : 202, -1);
            }
        }

        @Override
        public void close() throws InterruptedException {
            server.stop(0);
            try {
                shutdown(requests);
            } finally {
                shutdown(workers);
            }
        }
    }

    private static void shutdown(ExecutorService executor) throws InterruptedException {
        executor.shutdownNow();
        assertTrue(executor.awaitTermination(5, TimeUnit.SECONDS), "측정용 스레드가 종료되어야 한다");
    }
}

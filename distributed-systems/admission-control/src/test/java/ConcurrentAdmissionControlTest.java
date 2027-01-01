import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.net.http.WebSocket;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;

import static org.junit.jupiter.api.Assertions.*;

public class ConcurrentAdmissionControlTest {
    @Test
    @Timeout(90)
    @DisplayName("TC-002: 동시 요청 20건의 조회·할당을 원자적으로 처리하고 누락·중복 없이 완료한다")
    void shouldAdmitConcurrentRequestsWithoutExceedingInstanceCapacity() throws Exception {
        String uri = System.getProperty("redis.uri", "redis://127.0.0.1:16379");
        String namespace = "{tc002-" + UUID.randomUUID() + "}";
        AtomicLong clock = new AtomicLong(System.currentTimeMillis());
        Map<String, Long> syncTimes = new ConcurrentHashMap<>();
        // await가 countDown 트리거
        CyclicBarrier admissionsReady = new CyclicBarrier(20);
        CountDownLatch initialWorkers = new CountDownLatch(10);
        CountDownLatch beginWork = new CountDownLatch(1);
        var clients = Executors.newFixedThreadPool(20);
        var http = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(5)).build();
        List<WebSocket> sockets = new ArrayList<>();

        // 최초 작업을 보류하여 20건의 할당 결과와 대기 상태를 먼저 관찰한다.
        Runnable beforeWork = () -> {
            initialWorkers.countDown();
            await(beginWork);
        };
        try (RedisAdmissionStore observer = new RedisAdmissionStore(uri, namespace)) {
            try (RedisAdmissionStore store1 = new RedisAdmissionStore(uri, namespace);
                 RedisAdmissionStore store2 = new RedisAdmissionStore(uri, namespace);
                 AdmissionInstance instance1 = new AdmissionInstance("1", store1, Duration.ofSeconds(5),
                         beforeWork, () -> {}, request -> await(admissionsReady), request -> {}, true);
                 AdmissionInstance instance2 = new AdmissionInstance("2", store2, Duration.ofSeconds(5),
                         beforeWork, () -> {}, request -> await(admissionsReady), request -> {}, true)) {
                var instances = List.of(instance1, instance2);
                assertTrue(observer.slots().isEmpty());
                assertTrue(observer.running().isEmpty());
                assertTrue(observer.leases().isEmpty());
                assertTrue(observer.queue().isEmpty());
                assertTrue(observer.states().isEmpty());
                assertTrue(observer.audit().isEmpty());

                // 서버 20개 처리 스레드가 Lua 호출 직전 함께 출발하며 등록 순서는 고정하지 않는다.
                List<Future<HttpResponse<String>>> admissions = new ArrayList<>();
                for (int i = 0; i < 20; i++) {
                    int number = i;
                    admissions.add(clients.submit(() -> {
                        String request = id(number);
                        long syncTime = clock.updateAndGet(previous ->
                                Math.max(previous + 1, System.currentTimeMillis()));
                        syncTimes.put(request, syncTime);
                        return post(http, instances.get(number % 2),
                                "/admissions?request=" + request + "&syncTime=" + syncTime);
                    }));
                }
                Map<String, String> initialLeases = new HashMap<>();
                Set<String> queued = new HashSet<>();
                int[] granted = new int[2];
                for (int i = 0; i < 20; i++) {
                    var response = admissions.get(i).get(20, TimeUnit.SECONDS);
                    if (response.statusCode() == 201) {
                        String[] lease = response.body().split("\\|");
                        assertEquals(2, lease.length);
                        assertEquals(Integer.toString(i % 2 + 1), lease[0]);
                        assertFalse(lease[1].isBlank());
                        initialLeases.put(id(i), response.body());
                        granted[i % 2]++;
                    } else {
                        assertEquals(202, response.statusCode(), id(i));
                        assertEquals("QUEUED", response.body());
                        queued.add(id(i));
                    }
                }
                assertEquals(20, new HashSet<>(syncTimes.values()).size());
                assertArrayEquals(new int[]{5, 5}, granted);
                assertEquals(10, queued.size());
                assertEquals(Map.of("1", "5", "2", "5"), observer.slots());
                assertEquals(initialLeases, observer.leases());
                List<String> priority = queued.stream().sorted(
                        java.util.Comparator.comparingLong(syncTimes::get)).toList();
                assertEquals(priority, observer.queue());
                assertTrue(observer.running().isEmpty());
                assertEquals(0, instance1.active() + instance2.active());

                // 모든 소켓을 먼저 연결해 대기 요청이 반환 이벤트를 수신할 준비를 마친다.
                Map<String, ClientEvents> events = new HashMap<>();
                for (int i = 0; i < 20; i++) {
                    String request = id(i);
                    ClientEvents listener = new ClientEvents(request);
                    events.put(request, listener);
                    sockets.add(http.newWebSocketBuilder().connectTimeout(Duration.ofSeconds(5))
                            .buildAsync(instances.get(i % 2).websocket(request), listener)
                            .get(5, TimeUnit.SECONDS));
                }
                for (String request : queued) assertFalse(events.get(request).lease.isDone());

                List<Future<Void>> completions = new ArrayList<>();
                for (int i = 0; i < 20; i++) {
                    String request = id(i);
                    completions.add(clients.submit(() -> {
                        ClientEvents listener = events.get(request);
                        String lease = listener.lease.get(30, TimeUnit.SECONDS);
                        if (initialLeases.containsKey(request)) assertEquals(initialLeases.get(request), lease);
                        String[] parts = lease.split("\\|");
                        AdmissionInstance owner = instances.get(Integer.parseInt(parts[0]) - 1);
                        assertEquals(202, post(http, owner,
                                "/tasks?request=" + request + "&lease=" + parts[1]).statusCode());
                        listener.done.get(30, TimeUnit.SECONDS);
                        return null;
                    }));
                }
                await(initialWorkers);
                assertEquals(Map.of("1", "5", "2", "5"), observer.running());
                assertEquals(5, instance1.active());
                assertEquals(5, instance2.active());
                beginWork.countDown();
                for (Future<Void> completion : completions) completion.get(35, TimeUnit.SECONDS);

                verifyAudit(observer.audit(), syncTimes, priority);
                assertEquals(syncTimes.keySet(), observer.states().keySet());
                assertTrue(observer.states().values().stream().allMatch("FINISHED"::equals));
                assertEquals(Map.of("1", "0", "2", "0"), observer.slots());
                assertEquals(Map.of("1", "0", "2", "0"), observer.running());
                assertTrue(observer.queue().isEmpty());
                assertTrue(observer.leases().isEmpty());
                assertEquals(5, instance1.maxActive());
                assertEquals(5, instance2.maxActive());
                assertEquals(0, instance1.active() + instance2.active());
                assertTrue(instance1.failures().isEmpty(), () -> instance1.failures().toString());
                assertTrue(instance2.failures().isEmpty(), () -> instance2.failures().toString());
                System.out.println("TC-002 PASS: created=10, queued=10, completed=20, promoted=10, "
                        + "audit=90, maxRunning=[5,5], finalSlots=[0,0], finalQueue=0, finalLeases=0");
            } finally {
                beginWork.countDown();
                for (WebSocket socket : sockets) socket.abort();
                observer.cleanup();
            }
        } finally {
            beginWork.countDown();
            clients.shutdownNow();
            assertTrue(clients.awaitTermination(5, TimeUnit.SECONDS));
        }
    }

    // 최종 집계에서 드러나지 않는 순간적인 초과를 찾기 위해 전체 상태 변경을 재생한다.
    private static void verifyAudit(List<String> audit, Map<String, Long> syncTimes, List<String> priority) {
        Map<String, String> states = new HashMap<>();
        Map<String, String> leases = new HashMap<>();
        Set<String> waiting = new HashSet<>();
        Set<String> tokens = new HashSet<>();
        List<String> promotions = new ArrayList<>();
        int[] used = new int[3];
        int[] running = new int[3];
        int starts = 0, finishes = 0, releases = 0, queued = 0;
        assertEquals(90, audit.size());
        for (String row : audit) {
            String[] p = row.split("\\|");
            String kind = p[0], request = p[1], lease = p[2] + "|" + p[3];
            assertTrue(syncTimes.containsKey(request), row);
            assertEquals(syncTimes.get(request).longValue(), Long.parseLong(p[4]), row);
            int owner = p[2].equals("-") ? 0 : Integer.parseInt(p[2]);
            if (!kind.equals("QUEUE")) assertTrue(owner == 1 || owner == 2, row);
            switch (kind) {
                case "QUEUE" -> {
                    assertEquals(5, used[Integer.parseInt(request.substring(4)) % 2 + 1], row);
                    assertNull(states.put(request, "QUEUED"), row);
                    assertTrue(waiting.add(request), row);
                    queued++;
                }
                case "GRANT" -> {
                    if (waiting.remove(request)) {
                        assertEquals("QUEUED", states.get(request), row);
                        assertEquals(priority.get(promotions.size()), request, row);
                        promotions.add(request);
                    } else {
                        assertFalse(states.containsKey(request), row);
                        assertEquals(Integer.parseInt(request.substring(4)) % 2 + 1, owner, row);
                    }
                    assertTrue(tokens.add(p[3]), row);
                    assertNull(leases.put(request, lease), row);
                    states.put(request, "LEASED");
                    used[owner]++;
                }
                case "START" -> {
                    assertEquals("LEASED", states.put(request, "RUNNING"), row);
                    assertEquals(lease, leases.get(request), row);
                    running[owner]++;
                    starts++;
                }
                case "FINISH" -> {
                    assertEquals("RUNNING", states.put(request, "FINISHED"), row);
                    assertEquals(lease, leases.get(request), row);
                    running[owner]--;
                    finishes++;
                }
                case "RELEASE" -> {
                    assertEquals("FINISHED", states.get(request), row);
                    assertEquals(lease, leases.remove(request), row);
                    used[owner]--;
                    releases++;
                }
                default -> fail("예상하지 못한 이력: " + row);
            }
            assertEquals(used[1], Integer.parseInt(p[5]), row);
            assertEquals(used[2], Integer.parseInt(p[6]), row);
            assertEquals(running[1], Integer.parseInt(p[7]), row);
            assertEquals(running[2], Integer.parseInt(p[8]), row);
            assertEquals(waiting.size(), Integer.parseInt(p[9]), row);
            assertEquals(leases.size(), Integer.parseInt(p[10]), row);
            assertEquals(used[1] + used[2], leases.size(), row);
            for (int i = 1; i <= 2; i++) {
                assertTrue(used[i] >= 0 && used[i] <= 5, row);
                assertTrue(running[i] >= 0 && running[i] <= used[i], row);
            }
        }
        assertEquals(priority, promotions);
        assertEquals(10, queued);
        assertEquals(20, tokens.size());
        assertEquals(20, starts);
        assertEquals(20, finishes);
        assertEquals(20, releases);
        assertEquals(syncTimes.keySet(), states.keySet());
        assertTrue(states.values().stream().allMatch("FINISHED"::equals));
        assertTrue(waiting.isEmpty());
        assertTrue(leases.isEmpty());
    }

    private static HttpResponse<String> post(HttpClient client, AdmissionInstance instance, String path)
            throws Exception {
        return client.send(HttpRequest.newBuilder(instance.http(path)).timeout(Duration.ofSeconds(20))
                .POST(HttpRequest.BodyPublishers.noBody()).build(), HttpResponse.BodyHandlers.ofString());
    }

    private static String id(int number) { return String.format("req-%02d", number); }

    private static void await(CountDownLatch latch) {
        try {
            assertTrue(latch.await(15, TimeUnit.SECONDS), "동기화 신호 대기 시간 초과");
        } catch (InterruptedException failure) {
            Thread.currentThread().interrupt();
            throw new AssertionError(failure);
        }
    }

    private static void await(CyclicBarrier barrier) {
        try {
            barrier.await(15, TimeUnit.SECONDS);
        } catch (InterruptedException failure) {
            Thread.currentThread().interrupt();
            throw new AssertionError(failure);
        } catch (Exception failure) {
            throw new AssertionError(failure);
        }
    }

    private static final class ClientEvents implements WebSocket.Listener {
        final CompletableFuture<String> lease = new CompletableFuture<>();
        final CompletableFuture<Void> done = new CompletableFuture<>();
        private final String request;
        private final StringBuilder buffer = new StringBuilder();

        ClientEvents(String request) { this.request = request; }

        @Override
        public void onOpen(WebSocket socket) { socket.request(1); }

        @Override
        public CompletionStage<?> onText(WebSocket socket, CharSequence data, boolean last) {
            buffer.append(data);
            if (last) {
                String message = buffer.toString();
                buffer.setLength(0);
                String prefix = "LEASE|" + request + "|";
                if (message.startsWith(prefix)) lease.complete(message.substring(prefix.length()));
                else if (message.equals("DONE|" + request)) done.complete(null);
                else onError(socket, new AssertionError("예상하지 못한 알림: " + message));
            }
            socket.request(1);
            return null;
        }

        @Override
        public void onError(WebSocket socket, Throwable failure) {
            lease.completeExceptionally(failure);
            done.completeExceptionally(failure);
        }
    }
}

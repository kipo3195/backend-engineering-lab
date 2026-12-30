import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.net.http.WebSocket;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;

import static org.junit.jupiter.api.Assertions.*;

public class AdmissionControlTest {
    private static final long BASE_TIME = 1_800_000_000_000L;

    @Test
    @Timeout(90)
    @DisplayName("TC-001: 인스턴스별 슬롯 상한과 공통 대기열 우선순위를 유지하며 20건을 완료한다")
    void shouldAllocatePerInstanceSlotsAndDrainSharedQueueBySyncTime() throws Exception {
        String uri = System.getProperty("redis.uri", "redis://127.0.0.1:16379");
        String namespace = "{tc001-" + UUID.randomUUID() + "}";
        CountDownLatch[] admissionTurns = new CountDownLatch[21];
        for (int i = 0; i <= 20; i++) admissionTurns[i] = new CountDownLatch(i == 0 ? 0 : 1);
        Consumer<String> beforeAdmission = request -> await(admissionTurns[index(request)], 10);
        Consumer<String> afterAdmission = request -> admissionTurns[index(request) + 1].countDown();
        CountDownLatch ready = new CountDownLatch(20);
        CountDownLatch send = new CountDownLatch(1);
        CountDownLatch initialWorkers = new CountDownLatch(10);
        CountDownLatch beginWork = new CountDownLatch(1);
        CountDownLatch firstFivePromoted = new CountDownLatch(5);
        CountDownLatch allowSlowFinish = new CountDownLatch(1);
        Runnable beforeWork = () -> {
            initialWorkers.countDown();
            await(beginWork, 15);
        };
        ExecutorService clients = Executors.newFixedThreadPool(20);
        HttpClient http = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(5)).build();
        List<WebSocket> sockets = new ArrayList<>();

        try (RedisAdmissionStore observer = new RedisAdmissionStore(uri, namespace)) {
            try (RedisAdmissionStore store1 = new RedisAdmissionStore(uri, namespace);
                 RedisAdmissionStore store2 = new RedisAdmissionStore(uri, namespace);
                 AdmissionInstance instance1 = new AdmissionInstance("1", store1, Duration.ofSeconds(5),
                         beforeWork, () -> {}, beforeAdmission, afterAdmission);
                 AdmissionInstance instance2 = new AdmissionInstance("2", store2, Duration.ofSeconds(10),
                         beforeWork, () -> await(allowSlowFinish, 20), beforeAdmission, afterAdmission)) {
                List<AdmissionInstance> instances = List.of(instance1, instance2);
                assertTrue(observer.slots().isEmpty());
                assertTrue(observer.queue().isEmpty());
                assertTrue(observer.leases().isEmpty());
                assertTrue(observer.running().isEmpty());
                assertTrue(observer.states().isEmpty());

                List<Future<HttpResponse<String>>> admissions = new ArrayList<>();
                for (int i = 0; i < 20; i++) {
                    int number = i;
                    admissions.add(clients.submit(() -> {
                        ready.countDown();
                        await(send, 10);
                        return post(http, instances.get(number % 2), "/admissions?request=" + id(number)
                                + "&syncTime=" + syncTime(number));
                    }));
                }
                await(ready, 10);
                send.countDown();
                Map<String, String> initialLeases = new HashMap<>();
                for (int i = 0; i < 20; i++) {
                    var response = admissions.get(i).get(15, TimeUnit.SECONDS);
                    assertEquals(i < 10 ? 201 : 202, response.statusCode(), id(i));
                    if (i < 10) initialLeases.put(id(i), response.body());
                    else assertEquals("QUEUED", response.body());
                }
                assertEquals(Map.of("1", "5", "2", "5"), observer.slots());
                assertEquals(initialLeases, observer.leases());
                assertEquals(10, observer.queue().size());
                assertTrue(observer.running().isEmpty(), "권한 발급만으로 작업을 실행하면 안 된다");
                assertEquals(0, instance1.active() + instance2.active());

                Map<String, ClientEvents> events = new HashMap<>();
                for (int i = 0; i < 20; i++) {
                    String request = id(i);
                    ClientEvents listener = new ClientEvents(request, i >= 10 ? firstFivePromoted : null);
                    events.put(request, listener);
                    // Connect to the ingress instance, even if another instance owns the lease.
                    sockets.add(http.newWebSocketBuilder().connectTimeout(Duration.ofSeconds(5))
                            .buildAsync(instances.get(i % 2).websocket(request), listener)
                            .get(5, TimeUnit.SECONDS));
                }
                List<Future<Void>> completions = new ArrayList<>();
                for (int i = 0; i < 20; i++) {
                    String request = id(i);
                    completions.add(clients.submit(() -> {
                        ClientEvents listener = events.get(request);
                        String lease = listener.lease.get(40, TimeUnit.SECONDS);
                        if (initialLeases.containsKey(request)) assertEquals(initialLeases.get(request), lease);
                        String[] parts = lease.split("\\|");
                        AdmissionInstance owner = instances.get(Integer.parseInt(parts[0]) - 1);
                        var response = post(http, owner, "/tasks?request=" + request + "&lease=" + parts[1]);
                        assertEquals(202, response.statusCode(), request);
                        listener.done.get(40, TimeUnit.SECONDS);
                        return null;
                    }));
                }
                await(initialWorkers, 10);
                assertEquals(Map.of("1", "5", "2", "5"), observer.running());
                assertEquals(5, instance1.active());
                assertEquals(5, instance2.active());
                beginWork.countDown();
                // Keep instance 2's initial leases until five queued clients receive promotion.
                // Together with 5s/10s work this makes the common queue's reassignment observable.
                await(firstFivePromoted, 15);
                allowSlowFinish.countDown();
                for (Future<Void> completion : completions) completion.get(45, TimeUnit.SECONDS);

                assertEquals(20, observer.states().size());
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
                verifyAudit(observer.audit());
                System.out.println("TC-001 PASS: completed=20, queued=10, promoted=10, "
                        + "maxRunning=[5,5], finalSlots=[0,0], finalQueue=0, finalLeases=0");
            } finally {
                for (WebSocket socket : sockets) socket.abort();
                observer.cleanup();
            }
        } finally {
            beginWork.countDown();
            allowSlowFinish.countDown();
            send.countDown();
            for (CountDownLatch turn : admissionTurns) turn.countDown();
            clients.shutdownNow();
            assertTrue(clients.awaitTermination(5, TimeUnit.SECONDS));
        }
    }

    /** Replay every Redis transition independently; final totals alone miss temporary violations. */
    private static void verifyAudit(List<String> audit) {
        Map<String, Long> queued = new HashMap<>();
        Map<String, String> leases = new HashMap<>();
        Map<String, String> states = new HashMap<>();
        Set<String> tokens = new HashSet<>();
        int[] used = {0, 0, 0};
        int[] running = {0, 0, 0};
        List<String> queueArrival = new ArrayList<>();
        List<String> promotions = new ArrayList<>();
        int starts = 0, finishes = 0, releases = 0;
        assertEquals(90, audit.size());
        for (String row : audit) {
            String[] p = row.split("\\|");
            String kind = p[0], request = p[1];
            int owner = p[2].equals("-") ? 0 : Integer.parseInt(p[2]);
            assertEquals(syncTime(index(request)), Long.parseLong(p[4]));
            switch (kind) {
                case "QUEUE" -> {
                    assertEquals(5, used[1]);
                    assertEquals(5, used[2]);
                    assertNull(states.put(request, "QUEUED"));
                    assertNull(queued.put(request, Long.parseLong(p[4])));
                    queueArrival.add(request);
                }
                case "GRANT" -> {
                    if (!queued.isEmpty()) {
                        String expected = queued.entrySet().stream()
                                .min(Map.Entry.comparingByValue()).orElseThrow().getKey();
                        assertEquals(expected, request, "대기열의 최소 동기화 기준 시간을 먼저 할당해야 한다");
                        queued.remove(request);
                        assertEquals("QUEUED", states.get(request));
                        if (promotions.size() < 5) assertEquals(1, owner,
                                "2번 인스턴스에 귀속되지 않고 먼저 슬롯을 반환한 1번에서 실행해야 한다");
                        promotions.add(request);
                    } else assertFalse(states.containsKey(request));
                    assertTrue(owner == 1 || owner == 2);
                    assertTrue(used[owner] < 5, row);
                    used[owner]++;
                    assertNull(leases.put(request, p[2] + "|" + p[3]));
                    assertTrue(tokens.add(p[3]), "leaseId는 고유해야 한다");
                    states.put(request, "LEASED");
                }
                case "START" -> {
                    assertEquals("LEASED", states.put(request, "RUNNING"));
                    assertEquals(p[2] + "|" + p[3], leases.get(request));
                    running[owner]++;
                    starts++;
                }
                case "FINISH" -> {
                    assertEquals("RUNNING", states.put(request, "FINISHED"));
                    assertEquals(p[2] + "|" + p[3], leases.get(request));
                    running[owner]--;
                    finishes++;
                }
                case "RELEASE" -> {
                    assertEquals("FINISHED", states.get(request));
                    assertEquals(p[2] + "|" + p[3], leases.remove(request));
                    used[owner]--;
                    releases++;
                }
                default -> fail("Unexpected audit entry: " + row);
            }
            assertEquals(used[1], Integer.parseInt(p[5]), row);
            assertEquals(used[2], Integer.parseInt(p[6]), row);
            assertEquals(running[1], Integer.parseInt(p[7]), row);
            assertEquals(running[2], Integer.parseInt(p[8]), row);
            assertEquals(queued.size(), Integer.parseInt(p[9]), row);
            assertEquals(leases.size(), Integer.parseInt(p[10]), row);
            assertEquals(used[1] + used[2], leases.size(), row);
            for (int i = 1; i <= 2; i++) {
                assertTrue(used[i] >= 0 && used[i] <= 5, row);
                assertTrue(running[i] >= 0 && running[i] <= used[i], row);
            }
        }
        List<String> expected = queueArrival.stream()
                .sorted(Comparator.comparingLong(request -> syncTime(index(request)))).toList();
        assertEquals(10, queueArrival.size());
        assertNotEquals(queueArrival, expected, "요청 도착 순서와 우선순위가 달라야 한다");
        assertEquals(expected, promotions);
        assertEquals(20, tokens.size());
        assertEquals(20, starts);
        assertEquals(20, finishes);
        assertEquals(20, releases);
        assertEquals(20, states.size());
        assertTrue(states.values().stream().allMatch("FINISHED"::equals));
        assertTrue(queued.isEmpty());
        assertTrue(leases.isEmpty());
    }

    private static HttpResponse<String> post(HttpClient client, AdmissionInstance instance, String path)
            throws Exception {
        return client.send(HttpRequest.newBuilder(instance.http(path)).timeout(Duration.ofSeconds(15))
                .POST(HttpRequest.BodyPublishers.noBody()).build(), HttpResponse.BodyHandlers.ofString());
    }

    private static String id(int index) { return String.format("req-%02d", index); }
    private static int index(String id) { return Integer.parseInt(id.substring(4)); }
    private static long syncTime(int index) { return BASE_TIME + (20 - index) * 100L; }

    private static void await(CountDownLatch latch, int seconds) {
        try {
            assertTrue(latch.await(seconds, TimeUnit.SECONDS), "동기화 신호 대기 시간 초과");
        } catch (InterruptedException failure) {
            Thread.currentThread().interrupt();
            throw new AssertionError(failure);
        }
    }

    private static final class ClientEvents implements WebSocket.Listener {
        final CompletableFuture<String> lease = new CompletableFuture<>();
        final CompletableFuture<Void> done = new CompletableFuture<>();
        private final String request;
        private final CountDownLatch promoted;
        private final StringBuilder buffer = new StringBuilder();

        ClientEvents(String request, CountDownLatch promoted) {
            this.request = request;
            this.promoted = promoted;
        }

        @Override
        public void onOpen(WebSocket socket) { socket.request(1); }

        @Override
        public CompletionStage<?> onText(WebSocket socket, CharSequence data, boolean last) {
            buffer.append(data);
            if (last) {
                String message = buffer.toString();
                buffer.setLength(0);
                if (message.startsWith("LEASE|" + request + "|")) {
                    String value = message.substring(("LEASE|" + request + "|").length());
                    if (lease.complete(value) && promoted != null) promoted.countDown();
                } else if (message.equals("DONE|" + request)) done.complete(null);
                else onError(socket, new AssertionError("Unexpected notification: " + message));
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

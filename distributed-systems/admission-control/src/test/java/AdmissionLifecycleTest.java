import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.net.http.WebSocket;
import java.nio.file.Files;
import java.nio.file.Path;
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
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.BooleanSupplier;

import static org.junit.jupiter.api.Assertions.*;

public class AdmissionLifecycleTest {
    @Test
    @Timeout(240)
    @DisplayName("TC-003: TTL 누락 시 권한을 보존하고 새 PID의 Clear 복구 후 200건을 누락·중복 없이 정산한다")
    void shouldPreserveLeasesOnTtlLossAndRecoverBeforeReadmission() throws Exception {
        String uri = System.getProperty("redis.uri", "redis://127.0.0.1:16379");
        String namespace = "{tc003-" + UUID.randomUUID() + "}";
        Path logs = Files.createDirectories(Path.of("build", "tc003", namespace.substring(1, namespace.length() - 1)));
        var http = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(5)).build();
        var clients = Executors.newFixedThreadPool(200);
        var faults = Executors.newSingleThreadExecutor();
        var sockets = new ConcurrentLinkedQueue<WebSocket>();
        var processes = new ConcurrentLinkedQueue<Process>();
        var outcomes = new ConcurrentHashMap<String, String>();
        var responses = new ConcurrentHashMap<String, Integer>();
        AtomicLong oldPid = new AtomicLong(), newPid = new AtomicLong(), secondPid = new AtomicLong();
        Map<String, String> interrupted = new ConcurrentHashMap<>();
        try (var observer = new RedisAdmissionStore(uri, namespace, true)) {
            try {
                assertTrue(observer.slots().isEmpty());
                assertTrue(observer.leases().isEmpty());
                assertTrue(observer.queue().isEmpty());
                assertTrue(observer.states().isEmpty());
                assertTrue(observer.running().isEmpty());
                assertTrue(observer.instances().isEmpty());
                assertTrue(observer.audit().isEmpty());
                Process first = start(uri, namespace, "1", false, logs, processes);
                Process second = start(uri, namespace, "2", false, logs, processes);
                ready(observer, first, "1");
                ready(observer, second, "2");
                oldPid.set(first.pid());
                secondPid.set(second.pid());
                Process monitor = start(uri, namespace, "monitor", false, logs, processes);
                until(() -> Long.toString(monitor.pid()).equals(observer.control("monitor-pid")), 15,
                        "모니터 준비");
                String stableEndpoint = observer.control("endpoint-2");
                long began = System.nanoTime();

                // 요청 발행과 별도 스레드에서 실제 시간 기준으로 장애·프로세스 종료를 수행한다.
                Future<?> fault = faults.submit(() -> {
                    try {
                        sleepUntil(began + TimeUnit.SECONDS.toNanos(5));
                        assertEquals("FROZEN", observer.lifecycle("FREEZE", "1"));
                        assertTrue(first.isAlive(), "TTL 장애 시 API 프로세스는 살아 있어야 한다");
                        until(() -> "INACTIVE".equals(observer.instances().get("1")), 9,
                                "연속 TTL 누락 3회 감지");
                        Map<String, String> retained = owned(observer.leases(), "1");
                        assertFalse(retained.isEmpty(), "보존할 권한이 있어야 한다");
                        assertEquals(retained.size(), Integer.parseInt(observer.slots().get("1")));
                        assertTrue(retained.keySet().stream().allMatch(request ->
                                "RUNNING".equals(observer.states().get(request))));
                        sleepUntil(began + TimeUnit.SECONDS.toNanos(15));
                        assertEquals(retained, owned(observer.leases(), "1"), "비활성화만으로 회수하면 안 된다");
                        assertTrue(second.isAlive());
                        interrupted.putAll(retained);
                        first.destroyForcibly();
                        assertTrue(first.waitFor(5, TimeUnit.SECONDS));

                        // 재시작
                        Process restarted = start(uri, namespace, "1", true, logs, processes);
                        newPid.set(restarted.pid());
                        assertNotEquals(first.pid(), restarted.pid());
                        ready(observer, restarted, "1");
                        assertEquals("CLEAR", observer.instances().get("1"));
                        assertEquals(retained, owned(observer.leases(), "1"));
                        // Clear 구간에도 실제 요청과 2번의 완료·슬롯 반환이 겹치도록 관찰한다.
                        TimeUnit.SECONDS.sleep(4);
                        assertEquals("CLEAR", observer.instances().get("1"));
                        assertEquals(retained, owned(observer.leases(), "1"));
                        assertEquals(retained.size(), Integer.parseInt(observer.slots().get("1")));
                        observer.control("recover-1", Long.toString(restarted.pid()));
                        
                        until(() -> "ACTIVE".equals(observer.instances().get("1")), 5, "복구 후 재활성화");
                        for (var entry : retained.entrySet()) {
                            assertEquals("FAILED", observer.states().get(entry.getKey()));
                            assertNull(observer.lease(entry.getKey()));
                            String token = entry.getValue().split("\\|")[1];
                            assertEquals("INVALID_LEASE", observer.start(entry.getKey(), "1", token));
                            assertEquals("INVALID_LEASE", observer.finish(entry.getKey(), "1", token));
                        }
                    } catch (Exception failure) {
                        throw new RuntimeException(failure);
                    }
                });

                List<Future<?>> completions = new ArrayList<>();
                // 50개 배치, 초당 4건을 발행한다. 모든 요청은 고유한 시간 우선순위를 가진다.
                for (int batch = 0; batch < 50; batch++) {
                    sleepUntil(began + TimeUnit.SECONDS.toNanos(batch));
                    for (int offset = 0; offset < 4; offset++) {
                        int number = batch * 4 + offset;
                        completions.add(clients.submit(() -> {
                            String request = id(number);
                            try {
                                String receiving = Integer.toString(number % 2 + 1);
                                String path = "/admissions?request=" + request + "&syncTime=" + syncTime(number);
                                HttpResponse<String> response;
                                try {
                                    response = post(http, observer.control("endpoint-" + receiving), path);
                                } catch (java.io.IOException disconnected) {
                                    // 종료 순간의 전송 실패는 같은 ID로 정상 인스턴스에 넘겨 중복 등록을 막는다.
                                    response = post(http, stableEndpoint, path);
                                }
                                assertTrue(response.statusCode() == 201 || response.statusCode() == 202,
                                        request + ": " + response.statusCode() + " " + response.body());
                                assertNull(responses.put(request, response.statusCode()));
                                if (response.statusCode() == 202) assertEquals("QUEUED", response.body());
                                ClientEvents listener = new ClientEvents(request);
                                // 1번의 강제 종료와 분리하여 권한·실패·완료 알림을 관찰한다.
                                WebSocket socket = http.newWebSocketBuilder().connectTimeout(Duration.ofSeconds(5))
                                        .buildAsync(URI.create(stableEndpoint.replace("http:", "ws:")
                                                + "/events/" + request), listener).get(10, TimeUnit.SECONDS);
                                sockets.add(socket);
                                String lease = listener.lease.get(180, TimeUnit.SECONDS);
                                if (response.statusCode() == 201) assertEquals(response.body(), lease);
                                String[] parts = lease.split("\\|");
                                assertEquals(202, post(http, observer.control("endpoint-" + parts[0]),
                                        "/tasks?request=" + request + "&lease=" + parts[1]).statusCode(), request);
                                String outcome = listener.terminal.get(180, TimeUnit.SECONDS);
                                assertNull(outcomes.put(request, outcome));
                            } catch (Exception failure) {
                                throw new RuntimeException(request, failure);
                            }
                        }));
                    }
                }
                fault.get(10, TimeUnit.SECONDS);
                for (Future<?> completion : completions) completion.get(180, TimeUnit.SECONDS);
                assertEquals(200, responses.size());
                assertEquals(200, outcomes.size());
                assertEquals(observer.states(), outcomes);
                Set<String> failed = new HashSet<>();
                outcomes.forEach((request, state) -> { if (state.equals("FAILED")) failed.add(request); });
                assertEquals(interrupted.keySet(), failed);
                assertFalse(failed.isEmpty());
                assertTrue(outcomes.values().stream().allMatch(s -> s.equals("FINISHED") || s.equals("FAILED")));
                assertEquals(Map.of("1", "0", "2", "0"), observer.slots());
                assertEquals(Map.of("1", "0", "2", "0"), observer.running());
                assertTrue(observer.queue().isEmpty());
                assertTrue(observer.leases().isEmpty());
                assertEquals(Map.of("1", "ACTIVE", "2", "ACTIVE"), observer.instances());
                verifyAudit(observer.audit(), interrupted, oldPid.get(), newPid.get());
                until(() -> observer.metrics().size() == 6, 5, "PID별 Worker 관찰값");
                var metrics = observer.metrics();
                for (String generation : List.of("1-" + oldPid.get(), "1-" + newPid.get(), "2-" + secondPid.get())) {
                    int max = Integer.parseInt(metrics.get("max-" + generation));
                    assertTrue(max > 0 && max <= 5, generation + ": " + metrics);
                    assertEquals("0", metrics.get("errors-" + generation), metrics.toString());
                }
                for (Process process : processes) {
                    if (process.pid() != oldPid.get()) assertTrue(process.isAlive(), "프로세스 비정상 종료: " + process.pid());
                }
                System.out.println("TC-003 PASS: requests=200, finished=" + (200 - failed.size())
                        + ", failed=" + failed.size() + ", created=" + responses.values().stream().filter(s -> s == 201).count()
                        + ", queued=" + responses.values().stream().filter(s -> s == 202).count()
                        + ", oldPid=" + oldPid + ", newPid=" + newPid + ", metrics=" + metrics
                        + ", audit=" + observer.audit().size() + ", finalSlots=[0,0], finalQueue=0, finalLeases=0");
            } finally {
                faults.shutdownNow();
                clients.shutdownNow();
                // 실행 중인 비동기 작업을 정리한 후 전용 이름 공간을 지운다.
                faults.awaitTermination(5, TimeUnit.SECONDS);
                clients.awaitTermination(5, TimeUnit.SECONDS);
                for (WebSocket socket : sockets) socket.abort();
                for (Process process : processes) if (process.isAlive()) process.destroyForcibly();
                for (Process process : processes) assertTrue(process.waitFor(5, TimeUnit.SECONDS));
                Files.write(logs.resolve("audit.log"), observer.audit());
                observer.cleanup();
            }
        }
    }

    // 변경 이력을 별도의 메모리 모델로 재생하여 최종 합계에 가려지는 위반도 검출한다.
    private static void verifyAudit(List<String> audit, Map<String, String> interrupted, long oldPid, long newPid) {
        Map<String, String> states = new HashMap<>(), leases = new HashMap<>();
        Map<String, Integer> receiving = new HashMap<>();
        Set<String> waiting = new HashSet<>(), tokens = new HashSet<>(), failed = new HashSet<>();
        String[] instance = {"-", "ABSENT", "ABSENT"};
        String[] pids = {"-", "-", "-"};
        int[] used = new int[3], running = new int[3];
        int[] consecutiveMisses = new int[3];
        List<Integer> misses = new ArrayList<>();
        List<Long> missTimes = new ArrayList<>();
        int starts = 0, finishes = 0, releases = 0, revoked = 0, queued = 0, promoted = 0;
        int inactiveRequests = 0, clearRequests = 0, degradedFinishes = 0, clearFinishes = 0, resumedGrants = 0;
        int firstBoots = 0, recoveries = 0;
        boolean frozen = false, restarted = false, inactive = false;
        long freezeTime = 0, inactiveTime = 0, clearTime = 0, activeTime = 0;
        for (String row : audit) {
            String[] p = row.split("\\|");
            assertEquals(16, p.length, row);
            String kind = p[0], request = p[1], token = p[3], lease = p[2] + "|" + token;
            int owner = p[2].equals("-") ? 0 : Integer.parseInt(p[2]);
            long time = Long.parseLong(p[15]);
            switch (kind) {
                case "REQUEST" -> {
                    assertNull(receiving.put(request, owner), row);
                    assertEquals(syncTime(Integer.parseInt(request.substring(4))), Long.parseLong(p[4]), row);
                    if (owner == 1 && instance[1].equals("INACTIVE")) inactiveRequests++;
                    if (owner == 1 && instance[1].equals("CLEAR") && restarted) clearRequests++;
                }
                case "CLEAR" -> {
                    if (owner == 1) {
                        firstBoots++;
                        if (firstBoots == 2) {
                            assertTrue(inactive, row);
                            assertEquals("INACTIVE", instance[1], row);
                            assertEquals(Long.toString(oldPid), pids[1], row);
                            assertEquals(Long.toString(newPid), token, row);
                            assertEquals(interrupted, owned(leases, "1"), row);
                            restarted = true;
                            clearTime = time;
                        }
                    }
                    instance[owner] = "CLEAR";
                    pids[owner] = token;
                    consecutiveMisses[owner] = 0;
                }
                case "RECOVERED" -> {
                    assertEquals("CLEAR", instance[owner], row);
                    assertEquals(0, used[owner], row);
                    assertEquals(0, running[owner], row);
                    if (owner == 1 && restarted) {
                        assertEquals(interrupted.size(), revoked, row);
                        recoveries++;
                    }
                }
                case "ACTIVE" -> {
                    assertEquals("CLEAR", instance[owner], row);
                    assertEquals(0, used[owner], row);
                    if (owner == 1 && restarted) {
                        assertEquals(1, recoveries, row);
                        activeTime = time;
                        frozen = false;
                    }
                    instance[owner] = "ACTIVE";
                }
                case "FROZEN" -> {
                    assertEquals(1, owner, row);
                    assertEquals("ACTIVE", instance[1], row);
                    assertTrue(running[1] > 0, row);
                    assertFalse(frozen, row);
                    frozen = true;
                    freezeTime = time;
                }
                case "MISS" -> {
                    assertEquals("ACTIVE", instance[owner], row);
                    assertEquals(++consecutiveMisses[owner], Integer.parseInt(token), row);
                    if (owner == 1 && frozen && !restarted) {
                        misses.add(Integer.parseInt(token));
                        missTimes.add(time);
                    }
                }
                case "RESET" -> {
                    assertEquals("ACTIVE", instance[owner], row);
                    assertTrue(consecutiveMisses[owner] > 0, row);
                    assertEquals("0", token, row);
                    consecutiveMisses[owner] = 0;
                }
                case "INACTIVE" -> {
                    assertEquals(1, owner, row);
                    assertFalse(inactive, row);
                    assertEquals(3, consecutiveMisses[owner], row);
                    assertEquals(List.of(1, 2, 3), misses, row);
                    assertEquals("3", token, row);
                    assertEquals("ACTIVE", instance[1], row);
                    assertFalse(owned(leases, "1").isEmpty(), row);
                    assertEquals(interrupted, owned(leases, "1"), row);
                    instance[1] = "INACTIVE";
                    inactive = true;
                    inactiveTime = time;
                }
                case "QUEUE" -> {
                    assertTrue(receiving.containsKey(request), row);
                    assertNull(states.put(request, "QUEUED"), row);
                    if (waiting.isEmpty()) {
                        for (int i = 1; i <= 2; i++) {
                            assertTrue(!instance[i].equals("ACTIVE") || used[i] == 5, row);
                        }
                    }
                    assertTrue(waiting.add(request), row);
                    queued++;
                }
                case "GRANT" -> {
                    assertEquals("ACTIVE", instance[owner], row);
                    assertTrue(used[owner] < 5, row);
                    if (waiting.contains(request)) {
                        assertEquals(waiting.stream().min(Comparator.comparingLong(id ->
                                syncTime(Integer.parseInt(id.substring(4))))).orElseThrow(), request, row);
                        assertEquals("QUEUED", states.get(request), row);
                        waiting.remove(request);
                        promoted++;
                    } else {
                        assertFalse(states.containsKey(request), row);
                        assertTrue(waiting.isEmpty(), row);
                        int preferred = receiving.get(request);
                        int expected = instance[preferred].equals("ACTIVE") && used[preferred] < 5
                                ? preferred : 3 - preferred;
                        assertEquals(expected, owner, row);
                    }
                    assertTrue(tokens.add(token), row);
                    assertNull(leases.put(request, lease), row);
                    states.put(request, "LEASED");
                    used[owner]++;
                    if (owner == 1 && restarted) resumedGrants++;
                }
                case "START" -> {
                    assertEquals("ACTIVE", instance[owner], row);
                    assertEquals("LEASED", states.put(request, "RUNNING"), row);
                    assertEquals(lease, leases.get(request), row);
                    running[owner]++;
                    starts++;
                }
                case "FINISH" -> {
                    assertFalse(owner == 1 && frozen, row);
                    assertEquals("RUNNING", states.put(request, "FINISHED"), row);
                    assertEquals(lease, leases.get(request), row);
                    running[owner]--;
                    finishes++;
                    if (owner == 2 && frozen) degradedFinishes++;
                    if (owner == 2 && instance[1].equals("CLEAR")) clearFinishes++;
                }
                case "RELEASE" -> {
                    assertEquals("FINISHED", states.get(request), row);
                    assertEquals(lease, leases.remove(request), row);
                    used[owner]--;
                    releases++;
                }
                case "FAIL" -> {
                    assertEquals(1, owner, row);
                    assertEquals("CLEAR", instance[owner], row);
                    assertTrue(restarted, row);
                    assertEquals("RUNNING", states.put(request, "FAILED"), row);
                    assertEquals(interrupted.get(request), lease, row);
                    assertEquals(lease, leases.get(request), row);
                    assertTrue(failed.add(request), row);
                    running[owner]--;
                }
                case "REVOKE" -> {
                    assertEquals("CLEAR", instance[owner], row);
                    assertEquals("FAILED", states.get(request), row);
                    assertEquals(lease, leases.remove(request), row);
                    used[owner]--;
                    revoked++;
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
            assertEquals(instance[1], p[11], row);
            assertEquals(instance[2], p[12], row);
            assertEquals(pids[1], p[13], row);
            assertEquals(pids[2], p[14], row);
            for (int i = 1; i <= 2; i++) {
                assertTrue(used[i] >= 0 && used[i] <= 5, row);
                assertTrue(running[i] >= 0 && running[i] <= used[i], row);
            }
        }
        assertEquals(200, receiving.size());
        assertEquals(200, states.size());
        assertEquals(200, tokens.size());
        assertEquals(200, starts);
        assertEquals(200 - interrupted.size(), finishes);
        assertEquals(finishes, releases);
        assertEquals(interrupted.keySet(), failed);
        assertEquals(interrupted.size(), revoked);
        assertEquals(queued, promoted);
        assertTrue(queued > 0);
        assertEquals(2, firstBoots);
        assertEquals(1, recoveries);
        assertTrue(inactiveRequests > 0, "비활성 API 수신 검증 필요");
        assertTrue(clearRequests > 0, "Clear 중 API 수신 검증 필요");
        assertTrue(degradedFinishes > 0, "장애 중 2번 인스턴스 완료 필요");
        assertTrue(clearFinishes > 0, "Clear 중 2번 인스턴스 완료 필요");
        assertTrue(resumedGrants > 0, "재기동 후 1번 신규 할당 필요");
        assertTrue(inactiveTime >= freezeTime);
        for (int i = 1; i < missTimes.size(); i++) assertTrue(missTimes.get(i) - missTimes.get(i - 1) >= 2900);
        assertTrue(clearTime > inactiveTime);
        assertTrue(activeTime - clearTime >= 4000);
        assertTrue(waiting.isEmpty());
        assertTrue(leases.isEmpty());
        assertTrue(states.values().stream().allMatch(s -> s.equals("FINISHED") || s.equals("FAILED")));
        System.out.println("TC-003 audit: misses=" + misses + ", inactiveApiRequests=" + inactiveRequests
                + ", clearApiRequests=" + clearRequests + ", instance2DegradedFinishes=" + degradedFinishes
                + ", clearFinishes=" + clearFinishes + ", resumedGrants=" + resumedGrants
                + ", queued/promoted=" + queued + ", inactiveAfterFreezeMs=" + (inactiveTime - freezeTime)
                + ", clearDurationMs=" + (activeTime - clearTime));
    }

    private static Process start(String uri, String namespace, String id, boolean hold,
                                 Path logs, ConcurrentLinkedQueue<Process> processes) throws Exception {
        Process process = new ProcessBuilder(Path.of(System.getProperty("java.home"), "bin", "java").toString(),
                "-XX:ActiveProcessorCount=2", "-Xmx192m", "-cp", System.getProperty("verification.classpath"),
                LifecycleInstanceProcess.class.getName(), uri, namespace, id, Boolean.toString(hold))
                .redirectErrorStream(true).redirectOutput(logs.resolve(id + "-" + (hold ? "restart" : "initial") + ".log").toFile())
                .start();
        processes.add(process);
        return process;
    }

    private static void ready(RedisAdmissionStore observer, Process process, String id) throws Exception {
        until(() -> {
            assertTrue(process.isAlive(), "기동 실패: " + id + ", exit=" + (process.isAlive() ? "-" : process.exitValue()));
            return Long.toString(process.pid()).equals(observer.control("ready-" + id));
        }, 20, "인스턴스 " + id + " 준비");
    }

    private static Map<String, String> owned(Map<String, String> leases, String owner) {
        Map<String, String> result = new HashMap<>();
        leases.forEach((id, lease) -> { if (lease.startsWith(owner + "|")) result.put(id, lease); });
        return result;
    }

    private static HttpResponse<String> post(HttpClient http, String endpoint, String path) throws Exception {
        return http.send(HttpRequest.newBuilder(URI.create(endpoint + path)).timeout(Duration.ofSeconds(10))
                .POST(HttpRequest.BodyPublishers.noBody()).build(), HttpResponse.BodyHandlers.ofString());
    }
    private static String id(int number) { return String.format("req-%03d", number); }
    private static long syncTime(int number) { return 1_800_000_000_000L + number * 100L; }

    private static void until(BooleanSupplier condition, int seconds, String description) throws Exception {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(seconds);
        while (!condition.getAsBoolean()) {
            assertTrue(System.nanoTime() < deadline, description + " 시간 초과");
            TimeUnit.MILLISECONDS.sleep(25);
        }
    }
    private static void sleepUntil(long deadline) throws InterruptedException {
        long remaining = deadline - System.nanoTime();
        if (remaining > 0) TimeUnit.NANOSECONDS.sleep(remaining);
    }

    private static final class ClientEvents implements WebSocket.Listener {
        final CompletableFuture<String> lease = new CompletableFuture<>();
        final CompletableFuture<String> terminal = new CompletableFuture<>();
        private final String request;
        private final StringBuilder buffer = new StringBuilder();
        ClientEvents(String request) { this.request = request; }
        @Override public void onOpen(WebSocket socket) { socket.request(1); }
        @Override public CompletionStage<?> onText(WebSocket socket, CharSequence data, boolean last) {
            buffer.append(data);
            if (last) {
                String message = buffer.toString();
                buffer.setLength(0);
                String prefix = "LEASE|" + request + "|";
                if (message.startsWith(prefix)) lease.complete(message.substring(prefix.length()));
                else if (message.equals("DONE|" + request)) terminal.complete("FINISHED");
                else if (message.equals("FAILED|" + request)) terminal.complete("FAILED");
                else onError(socket, new AssertionError("예상하지 못한 알림: " + message));
            }
            socket.request(1);
            return null;
        }
        @Override public void onError(WebSocket socket, Throwable failure) {
            lease.completeExceptionally(failure);
            terminal.completeExceptionally(failure);
        }
    }
}

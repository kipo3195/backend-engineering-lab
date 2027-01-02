import io.lettuce.core.RedisClient;
import io.lettuce.core.ScriptOutputType;
import io.lettuce.core.api.StatefulRedisConnection;
import jakarta.servlet.http.HttpServlet;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;
import jakarta.websocket.*;
import jakarta.websocket.server.ServerContainer;
import jakarta.websocket.server.ServerEndpointConfig;
import org.apache.catalina.startup.Tomcat;
import org.apache.tomcat.websocket.server.WsSci;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicInteger;

/** MS-001: 서버별 독립 JVM, 50 Worker, 실제 CPU 연산과 cgroup 계측. */
public final class Measurement001Server {
    private final String id;
    private final int limit;
    private final long workNanos;
    private final RedisClient redis;
    private final StatefulRedisConnection<String, String> connection;
    private final String[] keys;
    private final String script;
    private final ExecutorService workers = Executors.newFixedThreadPool(50);
    private final ConcurrentMap<String, Session> sessions = new ConcurrentHashMap<>();
    private final ScheduledExecutorService sampler = Executors.newScheduledThreadPool(2);
    private final AtomicInteger active = new AtomicInteger(), maxActive = new AtomicInteger();
    private final ConcurrentLinkedQueue<Throwable> errors = new ConcurrentLinkedQueue<>();
    private final ResourceMeter meter = new ResourceMeter();
    private volatile boolean ready;

    private Measurement001Server(String uri, String namespace, String id, int limit, long workMillis)
            throws Exception {
        this.id = id;
        this.limit = limit;
        workNanos = TimeUnit.MILLISECONDS.toNanos(workMillis);
        keys = new String[]{"slots", "leases", "queue", "scores", "states", "running", "results",
                "instances", "sequence", "peaks", "heartbeat:1", "heartbeat:2", "events"};
        for (int i = 0; i < keys.length; i++) keys[i] = namespace + ":" + keys[i];
        try (var input = Measurement001Server.class.getResourceAsStream("/measurement-admission.lua")) {
            if (input == null) throw new IOException("measurement-admission.lua missing");
            script = new String(input.readAllBytes(), StandardCharsets.UTF_8);
        }
        redis = RedisClient.create(uri);
        connection = redis.connect();
        // CPU 경합 시 짧은 갱신 지연으로 만료되지 않도록 여유를 둔다. 장애 복구는 측정 범위 밖이다.
        connection.sync().hset(keys[7], id, "ACTIVE");
        heartbeat();
        sampler.scheduleAtFixedRate(() -> {
            try { heartbeat(); } catch (Throwable e) { errors.add(e); }
        }, 1, 1, TimeUnit.SECONDS);
        sampler.scheduleAtFixedRate(() -> {
            try { meter.sample(); } catch (Throwable e) { errors.add(e); }
        }, 0, 50, TimeUnit.MILLISECONDS);
    }

    private void heartbeat() {
        connection.sync().psetex(keys[9 + Integer.parseInt(id)], 30_000, id);
    }

    private String transition(String action, String request, String token, String score, String result) {
        return connection.sync().eval(script, ScriptOutputType.VALUE, keys,
                action, request, id, token, score, Integer.toString(limit), result);
    }

    private void serve(int port) throws Exception {
        Tomcat server = new Tomcat();
        Path base = Files.createTempDirectory("ms001-" + id);
        server.setBaseDir(base.toString());
        server.setPort(port);
        server.getConnector().setProperty("maxThreads", "64");
        // HTTP 연결 재사용 후 WebSocket upgrade 시 요청 수 한도의 close 응답을 방지한다.
        server.getConnector().setProperty("maxKeepAliveRequests", "-1");
        var context = server.addContext("", base.toString());
        context.setParentClassLoader(Measurement001Server.class.getClassLoader());
        context.addServletContainerInitializer(new WsSci(), null);
        Tomcat.addServlet(context, "default", new org.apache.catalina.servlets.DefaultServlet());
        context.addServletMappingDecoded("/", "default");
        Tomcat.addServlet(context, "api", new HttpServlet() {
            @Override protected void service(HttpServletRequest request, HttpServletResponse response)
                    throws IOException {
                try {
                    String path = request.getServletPath();
                    switch (path) {
                        case "/health" -> {
                            if (!ready) response.setStatus(503);
                            response.getWriter().print(ready ? "READY" : "STARTING");
                        }
                        case "/admissions" -> {
                            if (!request.getMethod().equals("POST")) { response.sendError(405); return; }
                            String result = transition("ADMIT", request.getParameter("request"), "-",
                                    request.getParameter("time"), "-");
                            response.setStatus(result.equals("QUEUED") ? 202 : 201);
                            response.getWriter().print(result);
                        }
                        case "/reset" -> {
                            if (!request.getMethod().equals("POST")) { response.sendError(405); return; }
                            meter.reset();
                            response.getWriter().print("RESET");
                        }
                        case "/metrics" -> response.getWriter().print(metrics());
                        default -> response.sendError(404);
                    }
                } catch (Throwable e) {
                    errors.add(e);
                    response.sendError(500);
                }
            }
        });
        for (String path : List.of("/health", "/admissions", "/reset", "/metrics"))
            context.addServletMappingDecoded(path, "api");
        server.start();
        var container = (ServerContainer) context.getServletContext().getAttribute(ServerContainer.class.getName());
        var config = ServerEndpointConfig.Builder.create(WorkEndpoint.class, "/work/{request}").build();
        config.getUserProperties().put("server", this);
        container.addEndpoint(config);
        ready = true;
        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            workers.shutdownNow();
            sampler.shutdownNow();
            try {
                workers.awaitTermination(5, TimeUnit.SECONDS);
                sampler.awaitTermination(5, TimeUnit.SECONDS);
                server.stop();
                server.destroy();
            } catch (Exception error) { error.printStackTrace(); }
            connection.close();
            redis.shutdown();
            try (var paths = Files.walk(base)) {
                for (Path path : paths.sorted(Comparator.reverseOrder()).toList()) Files.deleteIfExists(path);
            } catch (IOException error) { error.printStackTrace(); }
        }));
        System.out.println("READY instance=" + id + " slots=" + limit + " workers=50");
        server.getServer().await();
    }

    public static final class WorkEndpoint extends Endpoint {
        @Override public void onOpen(Session session, EndpointConfig config) {
            var server = (Measurement001Server) config.getUserProperties().get("server");
            String request = session.getPathParameters().get("request");
            session.getUserProperties().put("server", server);
            session.getUserProperties().put("request", request);
            session.setMaxIdleTimeout(60_000);
            if (server.sessions.putIfAbsent(request, session) != null) {
                server.fail(session, new IllegalStateException("Duplicate session: " + request));
                return;
            }
            session.addMessageHandler(String.class, message -> {
                try {
                    String[] p = message.split("\\|", -1);
                    if (p.length != 3 || !p[0].equals(request))
                        throw new IllegalArgumentException("request|time|lease required for this session");
                    server.startWork(session, p);
                } catch (Throwable e) { server.fail(session, e); }
            });
            // 작업 연결의 메시지 처리 준비가 끝났음을 알려준다.
            server.send(session, "READY|" + request);
        }

        @Override public void onClose(Session session, CloseReason reason) {
            var server = (Measurement001Server) session.getUserProperties().get("server");
            if (server != null) server.sessions.remove((String) session.getUserProperties().get("request"), session);
        }

        @Override public void onError(Session session, Throwable error) {
            if (session == null) return;
            var server = (Measurement001Server) session.getUserProperties().get("server");
            if (server != null) server.fail(session, error);
        }
    }

    private void startWork(Session session, String[] request) {
        String id = request[0], time = request[1], token = request[2];
        if (!transition("START", id, token, time, "-").equals("STARTED"))
            throw new IllegalStateException("Lease rejected: " + id);
        workers.execute(() -> {
            int current = active.incrementAndGet();
            maxActive.accumulateAndGet(current, Math::max);
            Work result;
            try { result = calculate(workNanos, id.hashCode()); }
            catch (Throwable error) { fail(session, error); return; }
            finally { active.decrementAndGet(); }
            try {
                String value = this.id + "|" + result.units + "|" + result.elapsedNanos + "|" + result.checksum;
                // 완료·반환·재할당·lease 알림 발행은 같은 Lua 실행에서 처리한다.
                if (!transition("FINISH", id, token, time, value).equals("FINISHED"))
                    throw new IllegalStateException("Cannot finish " + id);
                // 작업 완료는 작업용 WebSocket으로 직접 전송한다.
                send(session, "DONE|" + id + "|" + value);
            } catch (Throwable error) { fail(session, error); }
        });
    }

    private void send(Session session, String message) {
        try {
            synchronized (session) {
                if (!session.isOpen()) throw new IOException("Session closed before event delivery");
                session.getBasicRemote().sendText(message);
            }
        } catch (Throwable error) { fail(session, error); }
    }

    private void fail(Session session, Throwable error) {
        errors.add(error);
        try { session.close(new CloseReason(CloseReason.CloseCodes.UNEXPECTED_CONDITION, "measurement failed")); }
        catch (IOException ignored) { }
    }

    record Work(long units, long elapsedNanos, long checksum) { }

    static Work calculate(long duration, long seed) {
        // 1단위는 정수 점화식 256회다. 결과를 전달하여 연산이 제거되지 않게 한다.
        long start = System.nanoTime(), now = start, units = 0, value = seed;
        while (now - start < duration) {
            if (Thread.currentThread().isInterrupted()) throw new CancellationException();
            for (int i = 0; i < 256; i++) value = value * 2862933555777941757L + 3037000493L;
            long after = System.nanoTime();
            // 제한 시간을 넘겨 완료된 마지막 단위는 작업량에 포함하지 않는다.
            if (after - start <= duration) units++;
            now = after;
        }
        return new Work(units, now - start, value);
    }

    private String metrics() throws IOException {
        Map<String, String> values = meter.snapshot();
        values.put("instance", id);
        values.put("active", Integer.toString(active.get()));
        values.put("max_active", Integer.toString(maxActive.get()));
        values.put("errors", Integer.toString(errors.size()));
        values.put("transport", "separate-realtime-v1");
        values.put("role", "worker");
        values.put("sessions", Integer.toString(sessions.size()));
        values.put("finished", Long.toString(connection.sync().hvals(keys[4]).stream().filter("FINISHED"::equals).count()));
        values.put("result_count", Long.toString(connection.sync().hlen(keys[6])));
        values.put("units_total", Long.toString(connection.sync().hvals(keys[6]).stream()
                .mapToLong(value -> Long.parseLong(value.split("\\|")[1])).sum()));
        values.put("queue", Long.toString(connection.sync().zcard(keys[2])));
        values.put("leases", Long.toString(connection.sync().hlen(keys[1])));
        values.put("slots", connection.sync().hget(keys[0], id) == null ? "0" : connection.sync().hget(keys[0], id));
        values.put("running", connection.sync().hget(keys[5], id) == null ? "0" : connection.sync().hget(keys[5], id));
        values.put("max_running", connection.sync().hget(keys[9], id) == null ? "0" : connection.sync().hget(keys[9], id));
        StringBuilder text = new StringBuilder();
        values.forEach((k, v) -> text.append(k).append('=').append(v).append('\n'));
        return text.toString();
    }

    static final class ResourceMeter {
        private final Path cgroup = Path.of("/sys/fs/cgroup");
        private long start, cpuStart, samples, memorySum, memoryPeak;
        private boolean enabled;
        private long cpu() throws IOException {
            if (!Files.exists(cgroup.resolve("cpu.stat")))
                return ProcessHandle.current().info().totalCpuDuration().orElse(Duration.ZERO).toNanos();
            for (String line : Files.readAllLines(cgroup.resolve("cpu.stat")))
                if (line.startsWith("usage_usec ")) return Long.parseLong(line.substring(11).trim()) * 1000L;
            throw new IOException("cgroup cpu usage unavailable");
        }
        private long memory() throws IOException {
            if (!Files.exists(cgroup.resolve("memory.current"))) return -1;
            return Long.parseLong(Files.readString(cgroup.resolve("memory.current")).trim());
        }
        synchronized void reset() throws IOException {
            enabled = false;
            cpuStart = cpu();
            start = System.nanoTime();
            samples = memorySum = memoryPeak = 0;
            enabled = true;
            sample();
        }
        synchronized void sample() throws IOException {
            if (!enabled) return;
            long value = memory();
            if (value >= 0) { samples++; memorySum += value; memoryPeak = Math.max(memoryPeak, value); }
        }
        synchronized Map<String, String> snapshot() throws IOException {
            sample();
            long elapsed = System.nanoTime() - start;
            Map<String, String> result = new LinkedHashMap<>();
            result.put("resource_source", Files.exists(cgroup.resolve("cpu.stat")) ? "cgroup-v2" : "process-only");
            result.put("cpu_percent", Double.toString((cpu() - cpuStart) * 100.0 / elapsed));
            result.put("memory_mean_bytes", samples == 0 ? "NaN" : Double.toString(memorySum / (double) samples));
            result.put("memory_peak_bytes", samples == 0 ? "NaN" : Long.toString(memoryPeak));
            result.put("memory_samples", Long.toString(samples));
            result.put("resource_elapsed_ms", Double.toString(elapsed / 1e6));
            return result;
        }
    }

    public static void main(String[] args) throws Exception {
        // 새 JVM마다 동일한 짧은 연산 워밍업을 수행하며 측정 구간에서는 제외한다.
        for (int i = 0; i < 4; i++) {
            Work warmup = calculate(TimeUnit.MILLISECONDS.toNanos(250), i);
            System.out.println("warmup units=" + warmup.units + " checksum=" + warmup.checksum);
        }
        new Measurement001Server(args[0], args[1], args[2], Integer.parseInt(args[3]), Long.parseLong(args[4]))
                .serve(Integer.parseInt(args[5]));
    }
}

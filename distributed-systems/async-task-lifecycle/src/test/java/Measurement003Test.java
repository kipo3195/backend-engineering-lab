import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.*;
import java.net.*;
import java.net.http.*;
import java.nio.file.Path;
import java.sql.*;
import java.util.*;
import java.util.concurrent.*;

import static org.junit.jupiter.api.Assertions.*;

/** MS-003: 독립 JVM 두 개와 외부 Runner를 사용하는 재시작 측정. */
@Tag("measurement")
public class Measurement003Test {
    @TempDir Path directory;
    private static final int COUNT = 1000;
    private static final HttpClient CLIENT = HttpClient.newHttpClient();

    @Test void measurePersistenceAndRecovery() throws Exception {
        System.out.printf("Environment: Java %s, %s %s, %s, processors=%d%n",
                System.getProperty("java.version"), System.getProperty("os.name"),
                System.getProperty("os.version"), System.getProperty("os.arch"),
                Runtime.getRuntime().availableProcessors());
        System.out.println("scenario,mode,accept_ms,total_ms,tasks_per_s,request_write_ms,worker_write_ms,db_reads,db_writes,incomplete,selected,recovered,recovery_register_ms,recovery_complete_ms");
        for (String scenario : List.of("NORMAL", "REQUEST_RESTART", "WORKER_RESTART")) {
            for (String mode : List.of("IN_MEMORY", "DB")) measure(scenario, mode);
        }
    }

    private void measure(String scenario, String mode) throws Exception {
        int requestPort = freePort(), workerPort = freePort();
        while (workerPort == requestPort) workerPort = freePort();
        String prefix = directory.resolve(scenario + "-" + mode).toString();
        Service requests = null, workers = null;
        ExecutorService senders = Executors.newFixedThreadPool(2);
        List<Service> instances = new ArrayList<>();
        try {
            requests = new Service("request", mode, prefix + "-requests", requestPort, workerPort);
            instances.add(requests);
            workers = new Service("worker", mode, prefix + "-workers", workerPort, requestPort);
            instances.add(workers);
            long begin = System.nanoTime();
            List<Future<?>> submissions = new ArrayList<>();
            for (int id = 1; id <= COUNT; id++) {
                int taskId = id;
                submissions.add(senders.submit(() -> {
                    assertEquals("202", call(requestPort, "/submit?id=" + taskId));
                    return null;
                }));
            }
            for (Future<?> future : submissions) future.get(30, TimeUnit.SECONDS);
            long accepted = System.nanoTime();
            int incomplete = 0, selected = 0, recovered = 0;
            double registerMs = Double.NaN, completeMs = Double.NaN;
            if (scenario.equals("NORMAL")) {
                awaitFinished(requests, workers, COUNT, true);
            } else {
                TimeUnit.SECONDS.sleep(5);
                boolean requestRestart = scenario.equals("REQUEST_RESTART");
                Service old = requestRestart ? requests : workers;
                old.kill(); // OS 강제 종료 후 stdout drain까지 기다린다.
                Set<Integer> pending = new HashSet<>();
                for (var entry : old.rows.entrySet()) {
                    String[] row = entry.getValue();
                    boolean unfinished = requestRestart ? row[0].equals("ACCEPTED")
                            : !row[0].equals("FINISHED") || !row[1].equals("true");
                    if (unfinished) pending.add(entry.getKey());
                }
                incomplete = pending.size();
                assertTrue(incomplete > 0);
                TimeUnit.SECONDS.sleep(1);
                Service replacement = new Service(requestRestart ? "request" : "worker", mode,
                        prefix + (requestRestart ? "-requests" : "-workers"),
                        requestRestart ? requestPort : workerPort, requestRestart ? workerPort : requestPort);
                instances.add(replacement);
                if (mode.equals("DB")) old.rows.forEach(replacement.rows::putIfAbsent);
                if (requestRestart) requests = replacement; else workers = replacement;
                long recoveryBegin = System.nanoTime();
                String[] recovery = call(replacement.port, "/recover").split(",");
                selected = Integer.parseInt(recovery[0]);
                registerMs = Double.parseDouble(recovery[1]);
                if (mode.equals("DB")) {
                    awaitFinished(requests, workers, COUNT, !requestRestart);
                    for (int id : pending) {
                        String[] row = replacement.rows.get(id);
                        if (row != null && row[0].equals("FINISHED")
                                && (requestRestart || row[1].equals("true"))) recovered++;
                    }
                    assertEquals(incomplete, recovered);
                    assertEquals(incomplete, selected);
                } else {
                    // 빈 메모리 저장소가 원래 작업 ID 없이 복구하지 못함을 확인한다.
                    assertEquals(0, selected);
                    assertTrue(replacement.rows.isEmpty());
                    if (requestRestart) awaitWorkerCompletion(workers);
                    else {
                        // 종료 직전 전송 중이던 Callback의 잔여 처리를 기다린다.
                        TimeUnit.SECONDS.sleep(1);
                        assertTrue(requests.rows.values().stream().anyMatch(r -> r[0].equals("ACCEPTED")));
                    }
                }
                completeMs = mode.equals("DB") ? ms(System.nanoTime() - recoveryBegin) : Double.NaN;
            }
            long end = System.nanoTime();
            // 독립 Runner가 수신한 상태 이벤트를 검증하며 복구 서비스에는 전달하지 않는다.
            for (Service s : List.of(requests, workers)) {
                assertTrue(s.process.isAlive(), "서비스 조기 종료: " + s.output);
                if (scenario.equals("NORMAL") || mode.equals("DB")) {
                    assertEquals(COUNT, s.rows.size());
                    for (int id = 1; id <= COUNT; id++) {
                        assertEquals("FINISHED", s.rows.get(id)[0]);
                        assertEquals("result-" + id, s.rows.get(id)[2]);
                    }
                }
            }
            double requestWriteMs = 0, workerWriteMs = 0;
            long reads = 0, writes = 0;
            for (Service s : instances) {
                long[] metrics = s.process.isAlive() ? parseMetrics(call(s.port, "/metrics")) : s.metrics;
                if (s.role.equals("request")) requestWriteMs += ms(metrics[0]);
                else workerWriteMs += ms(metrics[0]);
                if (mode.equals("DB")) { reads += metrics[1]; writes += metrics[2]; }
            }
            System.out.printf(Locale.ROOT, "%s,%s,%.3f,%.3f,%.3f,%.3f,%.3f,%d,%d,%d,%d,%d,%.3f,%.3f%n",
                    scenario, mode, ms(accepted - begin), ms(end - begin),
                    scenario.equals("NORMAL") ? COUNT / ((end - begin) / 1e9) : Double.NaN,
                    requestWriteMs, workerWriteMs, reads, writes, incomplete, selected, recovered, registerMs, completeMs);
        } finally {
            senders.shutdownNow();
            assertTrue(senders.awaitTermination(5, TimeUnit.SECONDS));
            for (Service s : instances) s.kill();
        }
    }

    private static long[] parseMetrics(String line) {
        return Arrays.stream(line.split(",")).mapToLong(Long::parseLong).toArray();
    }
    private static int freePort() throws IOException {
        try (ServerSocket socket = new ServerSocket(0, 0, InetAddress.getLoopbackAddress())) {
            return socket.getLocalPort();
        }
    }
    private static void awaitFinished(Service requests, Service workers, int count, boolean delivered) throws Exception {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(100);
        while (System.nanoTime() < deadline) {
            if (requests.finished(false) == count && workers.finished(delivered) == count) return;
            assertTrue(requests.process.isAlive() && workers.process.isAlive());
            Thread.sleep(20);
        }
        fail("작업 완료 대기 시간 초과: request=" + requests.finished(false) + ", worker=" + workers.finished(true));
    }
    private static void awaitWorkerCompletion(Service workers) throws Exception {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(100);
        while (workers.finished(false) != COUNT && System.nanoTime() < deadline) Thread.sleep(20);
        assertEquals(COUNT, workers.finished(false));
    }
    static String call(int port, String path) throws Exception {
        HttpRequest request = HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + port + path))
                .timeout(java.time.Duration.ofSeconds(5)).POST(HttpRequest.BodyPublishers.noBody()).build();
        HttpResponse<String> response = CLIENT.send(request, HttpResponse.BodyHandlers.ofString());
        if (response.statusCode() != 200) throw new IOException("HTTP " + response.statusCode() + ": " + response.body());
        return response.body();
    }
    private static double ms(long nanos) { return nanos / 1e6; }

    private static final class Service {
        final String role;
        final int port;
        final Process process;
        final Thread reader;
        final Map<Integer, String[]> rows = new ConcurrentHashMap<>();
        final StringBuilder output = new StringBuilder();
        volatile long[] metrics = new long[3];
        Service(String role, String mode, String db, int port, int peer) throws Exception {
            this.role = role; this.port = port;
            String classpath = Path.of(Measurement003Test.class.getProtectionDomain().getCodeSource().getLocation().toURI())
                    + File.pathSeparator + Path.of(Class.forName("org.h2.Driver").getProtectionDomain().getCodeSource().getLocation().toURI());
            process = new ProcessBuilder(Path.of(System.getProperty("java.home"), "bin", "java").toString(),
                    "-cp", classpath, "Measurement003Service", role, mode, db, "" + port, "" + peer)
                    .redirectErrorStream(true).start();
            CountDownLatch ready = new CountDownLatch(1);
            reader = new Thread(() -> {
                try (BufferedReader input = process.inputReader()) {
                    String line;
                    while ((line = input.readLine()) != null) {
                        if (line.equals("READY")) ready.countDown();
                        else if (line.startsWith("ROW,")) {
                            String[] fields = line.split(",", -1);
                            rows.put(Integer.parseInt(fields[1]), new String[]{fields[2], fields[3], fields[4]});
                        } else if (line.startsWith("METRICS,")) metrics = parseMetrics(line.substring(8));
                        else synchronized (output) { output.append(line).append('\n'); }
                    }
                } catch (IOException e) { synchronized (output) { output.append(e); } }
            }, "ms003-output-" + role);
            reader.start();
            if (!ready.await(15, TimeUnit.SECONDS)) {
                kill();
                fail("서비스 시작 실패: " + output);
            }
        }
        long finished(boolean delivered) {
            return rows.values().stream().filter(r -> r[0].equals("FINISHED") && (!delivered || r[1].equals("true"))).count();
        }
        void kill() throws Exception {
            if (process.isAlive()) process.destroyForcibly();
            assertTrue(process.waitFor(10, TimeUnit.SECONDS));
            reader.join(5000);
            assertFalse(reader.isAlive());
        }
    }
}

/** 테스트 JVM과 분리된 서비스 프로세스. 정상 종료 훅 없이 OS 강제 종료한다. */
class Measurement003Service {
    record Row(int id, String state, boolean delivered, String result) { }
    private final boolean requester;
    private final int peer;
    private final Store store;
    private final ExecutorService workers = Executors.newFixedThreadPool(2);
    private final ScheduledExecutorService poller = Executors.newSingleThreadScheduledExecutor();
    private final HttpClient client = HttpClient.newHttpClient();
    private final Set<Integer> scheduled = ConcurrentHashMap.newKeySet();
    private volatile Throwable failure;

    Measurement003Service(String[] args) throws Exception {
        requester = args[0].equals("request"); peer = Integer.parseInt(args[4]);
        store = new Store(args[1].equals("DB"), args[2]);
        var server = com.sun.net.httpserver.HttpServer.create(new InetSocketAddress("127.0.0.1", Integer.parseInt(args[3])), 0);
        server.setExecutor(Executors.newFixedThreadPool(2));
        server.createContext("/", exchange -> {
            String response;
            int status = 200;
            try {
                if (failure != null) throw new IllegalStateException("비동기 처리 실패", failure);
                String path = exchange.getRequestURI().getPath();
                String query = exchange.getRequestURI().getQuery();
                int id = query == null ? 0 : Integer.parseInt(query.substring(3));
                response = switch (path) {
                    case "/submit" -> {
                        store.save(new Row(id, "INIT", false, ""), true);
                        invoke("/accept?id=" + id);
                        store.accept(id); // 빠른 Callback으로 FINISHED가 된 경우 역전하지 않는다.
                        yield "202";
                    }
                    case "/accept" -> {
                        store.save(new Row(id, "INIT", false, ""), true);
                        schedule(id);
                        yield "202";
                    }
                    case "/callback" -> {
                        store.save(new Row(id, "FINISHED", false, "result-" + id), false);
                        yield "202";
                    }
                    case "/result" -> {
                        Row row = store.find(id);
                        yield row == null ? "MISSING" : row.state + "," + row.result;
                    }
                    case "/recover" -> recover();
                    case "/metrics" -> store.metrics();
                    default -> throw new IllegalArgumentException(path);
                };
            } catch (Exception e) {
                status = 500; response = e.toString();
                e.printStackTrace(System.out);
            }
            byte[] body = response.getBytes(java.nio.charset.StandardCharsets.UTF_8);
            try (exchange) { exchange.sendResponseHeaders(status, body.length); exchange.getResponseBody().write(body); }
        });
        server.start();
        System.out.println("READY");
    }
    public static void main(String[] args) throws Exception { new Measurement003Service(args); }

    private String recover() throws Exception {
        long begin = System.nanoTime();
        List<Row> pending = store.pending(requester);
        if (requester) {
            poller.scheduleAtFixedRate(() -> {
                try {
                    for (Row row : store.pending(true)) {
                        String[] result;
                        try { result = invoke("/result?id=" + row.id).split(",", -1); }
                        catch (IOException e) { continue; }
                        if (result[0].equals("FINISHED")) store.save(new Row(row.id, "FINISHED", false, result[1]), false);
                    }
                } catch (Throwable e) { failure = e; }
            }, 1, 1, TimeUnit.SECONDS);
        } else {
            for (Row row : pending) {
                if (row.state.equals("FINISHED")) workers.submit(() -> {
                    try { deliver(row); } catch (Throwable e) { failure = e; }
                });
                else schedule(row.id);
            }
        }
        return pending.size() + "," + ((System.nanoTime() - begin) / 1e6);
    }
    private void schedule(int id) {
        if (scheduled.add(id)) workers.submit(() -> {
            try {
                store.save(new Row(id, "RUNNING", false, ""), false);
                Thread.sleep(100);
                Row finished = new Row(id, "FINISHED", false, "result-" + id);
                store.save(finished, false);
                deliver(finished);
            } catch (Throwable e) { failure = e; }
        });
    }
    private void deliver(Row row) throws Exception {
        try {
            if (invoke("/callback?id=" + row.id).equals("202"))
                store.save(new Row(row.id, "FINISHED", true, row.result), false);
        } catch (IOException e) {
            // 요청 서비스 중단 중 Callback은 재전송하지 않고 요청 측 Polling으로 복구한다.
        }
    }
    private String invoke(String path) throws Exception {
        HttpRequest request = HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + peer + path))
                .timeout(java.time.Duration.ofSeconds(3)).POST(HttpRequest.BodyPublishers.noBody()).build();
        var response = client.send(request, HttpResponse.BodyHandlers.ofString());
        if (response.statusCode() != 200) throw new IOException("HTTP " + response.statusCode());
        return response.body();
    }

    private static final class Store {
        private final Map<Integer, Row> memory = new ConcurrentHashMap<>();
        private final Connection db;
        private long writeNanos, reads, writes;
        Store(boolean persistent, String path) throws Exception {
            db = persistent ? DriverManager.getConnection("jdbc:h2:file:" + Path.of(path).toAbsolutePath() + ";WRITE_DELAY=0") : null;
            if (db != null) try (var s = db.createStatement()) {
                s.execute("CREATE TABLE IF NOT EXISTS tasks(id INT PRIMARY KEY,state VARCHAR(20),delivered BOOLEAN,result_text VARCHAR(100))");
                s.execute("CREATE INDEX IF NOT EXISTS state_idx ON tasks(state,delivered)");
            }
        }
        synchronized void accept(int id) throws Exception {
            long begin = System.nanoTime();
            Row observed;
            if (db == null) {
                memory.computeIfPresent(id, (key, row) -> row.state.equals("INIT") ? new Row(id, "ACCEPTED", false, "") : row);
                observed = memory.get(id);
            } else {
                try (var s = db.prepareStatement("UPDATE tasks SET state='ACCEPTED' WHERE id=? AND state='INIT'")) {
                    s.setInt(1, id); s.executeUpdate();
                }
                Row previous = latest.get(id);
                observed = previous.state.equals("INIT") ? new Row(id, "ACCEPTED", false, "") : previous;
            }
            writes++; writeNanos += System.nanoTime() - begin;
            emit(observed);
            System.out.println("METRICS," + metrics());
        }
        private final Map<Integer, Row> latest = new HashMap<>();
        synchronized void save(Row row, boolean insert) throws Exception {
            long begin = System.nanoTime();
            if (db == null) {
                if (insert ? memory.putIfAbsent(row.id, row) != null : memory.replace(row.id, row) == null)
                    throw new IllegalStateException("상태 저장 실패 " + row.id);
            } else try (var s = db.prepareStatement(insert
                    ? "INSERT INTO tasks(state,delivered,result_text,id) VALUES (?,?,?,?)"
                    : "UPDATE tasks SET state=?,delivered=?,result_text=? WHERE id=?")) {
                s.setString(1, row.state); s.setBoolean(2, row.delivered); s.setString(3, row.result); s.setInt(4, row.id);
                if (s.executeUpdate() != 1) throw new SQLException("상태 저장 실패 " + row.id);
            }
            writes++; writeNanos += System.nanoTime() - begin;
            emit(row);
            System.out.println("METRICS," + metrics());
        }
        synchronized Row find(int id) throws Exception {
            reads++;
            Row result;
            if (db == null) result = memory.get(id);
            else try (var s = db.prepareStatement("SELECT * FROM tasks WHERE id=?")) {
                s.setInt(1, id);
                try (var rows = s.executeQuery()) { result = rows.next() ? read(rows) : null; }
            }
            System.out.println("METRICS," + metrics());
            return result;
        }
        synchronized List<Row> pending(boolean requester) throws Exception {
            reads++;
            List<Row> result;
            if (db == null) result = memory.values().stream().filter(r -> requester ? r.state.equals("ACCEPTED")
                    : r.state.equals("INIT") || r.state.equals("RUNNING") || !r.delivered).toList();
            else try (var s = db.prepareStatement(requester
                    ? "SELECT * FROM tasks WHERE state='ACCEPTED' ORDER BY id"
                    : "SELECT * FROM tasks WHERE state IN ('INIT','RUNNING') OR (state='FINISHED' AND delivered=FALSE) ORDER BY id");
                      var rows = s.executeQuery()) {
                result = new ArrayList<>();
                while (rows.next()) result.add(read(rows));
            }
            System.out.println("METRICS," + metrics());
            return result;
        }
        private Row read(ResultSet rows) throws SQLException {
            return new Row(rows.getInt("id"), rows.getString("state"), rows.getBoolean("delivered"), rows.getString("result_text"));
        }
        private void emit(Row row) {
            latest.put(row.id, row);
            System.out.println("ROW," + row.id + "," + row.state + "," + row.delivered + "," + row.result);
        }
        synchronized String metrics() { return writeNanos + "," + reads + "," + writes; }
    }
}

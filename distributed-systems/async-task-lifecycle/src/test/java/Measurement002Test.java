import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.sql.Connection;
import java.sql.DriverManager;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** MS-002: 실제 파일 DB와 프로세스 내부 서비스 호출을 사용하는 결과 전달 측정. */
@Tag("measurement")
public class Measurement002Test {
    private static final int REQUESTS = 100;
    private static final long SECOND = TimeUnit.SECONDS.toNanos(1);
    private enum Mode { CALLBACK_ONLY, POLLING_ONLY, HYBRID }
    private record Result(int completed, int applied, int callbacks, int polls,
                          double mean, double p95, double max,
                          double callbackMean, double pollMean, int scans, int apiCalls) { }

    @TempDir Path directory;

    @Test
    void measureResultDelivery() throws Exception {
        System.out.printf("Environment: Java %s, %s %s, %s, processors=%d%n",
                System.getProperty("java.version"), System.getProperty("os.name"),
                System.getProperty("os.version"), System.getProperty("os.arch"),
                Runtime.getRuntime().availableProcessors());
        System.out.println("loss,mode,completed,applied,callback_applied,poll_applied,mean_ms,p95_ms,max_ms,callback_mean_ms,poll_mean_ms,db_scans,api_calls");
        // 고정된 순서의 단일 라운드. 각 실행에 새 DB와 실행기를 사용한다.
        for (boolean loss : new boolean[]{false, true}) {
            for (Mode mode : Mode.values()) {
                try (Run run = new Run(directory.resolve(mode + "-" + loss), mode, loss)) {
                    Result r = run.measure();
                    assertEquals(REQUESTS, r.completed);
                    int expected = mode == Mode.CALLBACK_ONLY && loss ? 80 : REQUESTS;
                    assertEquals(expected, r.applied);
                    assertEquals(r.applied, r.callbacks + r.polls);
                    assertEquals(mode == Mode.CALLBACK_ONLY ? 0 : 59, r.scans);
                    System.out.printf(Locale.ROOT,
                            "%s,%s,%d,%d,%d,%d,%.3f,%.3f,%.3f,%.3f,%.3f,%d,%d%n",
                            loss, mode, r.completed, r.applied, r.callbacks, r.polls,
                            r.mean, r.p95, r.max, r.callbackMean, r.pollMean, r.scans, r.apiCalls);
                }
            }
        }
    }

    private static final class Run implements AutoCloseable {
        private final Store requests;
        private final Store tasks;
        private final Mode mode;
        private final boolean loss;
        private final ExecutorService requestThreads = Executors.newFixedThreadPool(2);
        private final ExecutorService workers = Executors.newFixedThreadPool(2);
        private final ScheduledExecutorService scheduler = Executors.newSingleThreadScheduledExecutor();
        private final List<Future<?>> jobs = new java.util.concurrent.CopyOnWriteArrayList<>();
        private Future<?> polling;
        private long deadline;
        private int scans;
        private int apiCalls;

        Run(Path path, Mode mode, boolean loss) throws Exception {
            this.mode = mode;
            this.loss = loss;
            requests = new Store(Path.of(path + "-requests"));
            tasks = new Store(Path.of(path + "-tasks"));
        }

        Result measure() throws Exception {
            long started = System.nanoTime();
            deadline = started + 60 * SECOND;
            if (mode != Mode.CALLBACK_ONLY) {
                // t=1..59초에 실행한다. 60초 경계의 실행은 측정 대상에서 제외한다.
                polling = scheduler.scheduleAtFixedRate(() -> {
                    try {
                        poll();
                    } catch (Exception e) {
                        throw new RuntimeException(e);
                    }
                }, 1, 1, TimeUnit.SECONDS);
            }
            List<Future<?>> submissions = new ArrayList<>();
            for (int id = 1; id <= REQUESTS; id++) {
                int taskId = id;
                submissions.add(requestThreads.submit(() -> {
                    requests.insert(taskId, System.nanoTime() + SECOND);
                    // 작업 서비스 수신과 DB 저장 이후 별도의 작업 풀에 등록한다.
                    tasks.insert(taskId, 0);
                    jobs.add(workers.submit(() -> {
                        Thread.sleep(700);
                        long completedAt = System.nanoTime();
                        tasks.complete(taskId, completedAt, "result-" + taskId);
                        if (mode != Mode.POLLING_ONLY && !(loss && taskId >= 81)) {
                            // 네트워크 전송을 생략한 동기 서비스 호출. 재전송하지 않는다.
                            requests.apply(taskId, completedAt, "result-" + taskId, "CALLBACK", deadline);
                        }
                        return null;
                    }));
                    return null;
                }));
            }
            for (Future<?> submission : submissions) {
                submission.get(10, TimeUnit.SECONDS);
            }
            long remaining;
            while ((remaining = deadline - System.nanoTime()) > 0) {
                TimeUnit.NANOSECONDS.sleep(remaining);
            }
            // Future.get으로 주기 작업 예외를 확인한 뒤 중단한다.
            if (polling != null) {
                if (polling.isDone()) polling.get();
                polling.cancel(false);
            }
            scheduler.shutdown();
            assertTrue(scheduler.awaitTermination(5, TimeUnit.SECONDS));
            for (Future<?> job : jobs) job.get(5, TimeUnit.SECONDS);
            assertEquals(REQUESTS, jobs.size());
            assertEquals(REQUESTS, requests.count());
            assertEquals(REQUESTS, tasks.count());
            List<Double> latencies = new ArrayList<>();
            List<Double> callbackLatencies = new ArrayList<>();
            List<Double> pollLatencies = new ArrayList<>();
            int completed = 0;
            for (int id = 1; id <= REQUESTS; id++) {
                Stored task = tasks.find(id);
                Stored request = requests.find(id);
                assertTrue(task.completedAt > 0 && task.completedAt < deadline);
                completed++;
                if (request.appliedAt > 0) {
                    assertEquals("FINISHED", request.state);
                    assertEquals(task.result, request.result);
                    assertEquals(task.completedAt, request.completedAt);
                    assertTrue(request.appliedAt >= task.completedAt && request.appliedAt < deadline);
                    double delay = (request.appliedAt - task.completedAt) / 1_000_000.0;
                    latencies.add(delay);
                    (request.source.equals("CALLBACK") ? callbackLatencies : pollLatencies).add(delay);
                } else {
                    assertTrue(mode == Mode.CALLBACK_ONLY && loss && id >= 81);
                    assertEquals("ACCEPTED", request.state);
                }
            }
            latencies.sort(Double::compare);
            return new Result(completed, latencies.size(), callbackLatencies.size(), pollLatencies.size(),
                    mean(latencies), latencies.get((int) Math.ceil(latencies.size() * 0.95) - 1),
                    latencies.get(latencies.size() - 1), mean(callbackLatencies), mean(pollLatencies), scans, apiCalls);
        }

        private void poll() throws Exception {
            long now = System.nanoTime();
            if (now >= deadline) return;
            scans++;
            for (int id : requests.due(now)) {
                if (System.nanoTime() >= deadline) break;
                apiCalls++;
                Stored task = tasks.find(id); // 작업 결과 조회 API의 프로세스 내부 구현.
                if (task.completedAt > 0) {
                    requests.apply(id, task.completedAt, task.result, "POLL", deadline);
                } else {
                    requests.defer(id, System.nanoTime() + SECOND);
                }
            }
        }

        @Override public void close() throws Exception {
            for (ExecutorService executor : List.of(scheduler, requestThreads, workers)) {
                executor.shutdownNow();
                assertTrue(executor.awaitTermination(5, TimeUnit.SECONDS));
            }
            requests.close();
            tasks.close();
        }
    }

    private record Stored(String state, long completedAt, long appliedAt, String result, String source) { }

    /** 서비스마다 별도 파일 DB. JDBC auto-commit으로 각 변경을 커밋한다. */
    private static final class Store implements AutoCloseable {
        private final Connection db;
        Store(Path path) throws Exception {
            db = DriverManager.getConnection("jdbc:h2:file:" + path.toAbsolutePath());
            try (var statement = db.createStatement()) {
                statement.execute("""
                        CREATE TABLE tasks (id INT PRIMARY KEY, state VARCHAR(20), next_poll_at BIGINT,
                        completed_at BIGINT DEFAULT 0, applied_at BIGINT DEFAULT 0,
                        result_text VARCHAR(100), source VARCHAR(20))
                        """);
                statement.execute("CREATE INDEX due_tasks ON tasks(state, next_poll_at)");
            }
        }
        synchronized void insert(int id, long next) throws Exception {
            try (var s = db.prepareStatement("INSERT INTO tasks(id,state,next_poll_at) VALUES (?,'ACCEPTED',?)")) {
                s.setInt(1, id); s.setLong(2, next); assertEquals(1, s.executeUpdate());
            }
        }
        synchronized void complete(int id, long at, String result) throws Exception {
            try (var s = db.prepareStatement("UPDATE tasks SET state='FINISHED',completed_at=?,result_text=? WHERE id=?")) {
                s.setLong(1, at); s.setString(2, result); s.setInt(3, id); assertEquals(1, s.executeUpdate());
            }
        }
        synchronized void apply(int id, long completedAt, String result, String source, long deadline) throws Exception {
            long at = System.nanoTime();
            if (at >= deadline) return;
            // Callback/Polling의 중복 수신에도 최초 전이와 반영 시각을 보존한다.
            try (var s = db.prepareStatement("""
                    UPDATE tasks SET state='FINISHED',completed_at=?,applied_at=?,result_text=?,source=?
                    WHERE id=? AND state='ACCEPTED'
                    """)) {
                s.setLong(1, completedAt); s.setLong(2, at); s.setString(3, result);
                s.setString(4, source); s.setInt(5, id); s.executeUpdate();
            }
        }
        synchronized List<Integer> due(long now) throws Exception {
            try (var s = db.prepareStatement("SELECT id FROM tasks WHERE state='ACCEPTED' AND next_poll_at<=? ORDER BY id")) {
                s.setLong(1, now);
                try (var rows = s.executeQuery()) {
                    List<Integer> ids = new ArrayList<>();
                    while (rows.next()) ids.add(rows.getInt(1));
                    return ids;
                }
            }
        }
        synchronized void defer(int id, long next) throws Exception {
            try (var s = db.prepareStatement("UPDATE tasks SET next_poll_at=? WHERE id=? AND state='ACCEPTED'")) {
                s.setLong(1, next); s.setInt(2, id); s.executeUpdate();
            }
        }
        synchronized Stored find(int id) throws Exception {
            try (var s = db.prepareStatement("SELECT * FROM tasks WHERE id=?")) {
                s.setInt(1, id);
                try (var rows = s.executeQuery()) {
                    assertTrue(rows.next());
                    return new Stored(rows.getString("state"), rows.getLong("completed_at"),
                            rows.getLong("applied_at"), rows.getString("result_text"), rows.getString("source"));
                }
            }
        }
        synchronized int count() throws Exception {
            try (var s = db.createStatement(); var rows = s.executeQuery("SELECT COUNT(*) FROM tasks")) {
                rows.next(); return rows.getInt(1);
            }
        }
        @Override public void close() throws Exception { db.close(); }
    }

    private static double mean(List<Double> values) {
        return values.stream().mapToDouble(Double::doubleValue).average().orElse(Double.NaN);
    }
}

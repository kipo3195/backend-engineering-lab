import java.net.URI;
import java.net.http.*;
import java.nio.file.*;
import java.time.Duration;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicInteger;

/** 부하 발생기는 서버 자원 제한 밖에서 실행하며 요청별 원시 결과를 남긴다. */
public final class Measurement001Client {
    private static final HttpClient HTTP = HttpClient.newBuilder().version(HttpClient.Version.HTTP_1_1)
            .connectTimeout(Duration.ofSeconds(10)).build();

    private static HttpResponse<String> request(String url, boolean post) throws Exception {
        var builder = HttpRequest.newBuilder(URI.create(url)).timeout(Duration.ofSeconds(30));
        if (post) builder.POST(HttpRequest.BodyPublishers.noBody());
        var pending = HTTP.sendAsync(builder.build(), HttpResponse.BodyHandlers.ofString());
        try { return pending.get(30, TimeUnit.SECONDS); }
        catch (Exception failure) { pending.cancel(true); throw failure; }
    }

    static final class Events implements WebSocket.Listener {
        final String request;
        final boolean notificationOnly;
        volatile boolean closing;
        // 서버로 부터 소켓 연결 완료를 수신하기까지 대기를 위한 장치 
        final CompletableFuture<Void> ready = new CompletableFuture<>();
        final CompletableFuture<String> lease = new CompletableFuture<>();
        final CompletableFuture<String> result = new CompletableFuture<>();
        final CompletableFuture<Void> closed = new CompletableFuture<>();
        final AtomicInteger leaseEvents = new AtomicInteger();
        final StringBuilder buffer = new StringBuilder();
        Events(String request, boolean notificationOnly) {
            this.request = request;
            this.notificationOnly = notificationOnly;
        }
        @Override public void onOpen(WebSocket socket) { socket.request(1); }
        @Override public CompletionStage<?> onText(WebSocket socket, CharSequence text, boolean last) {
            buffer.append(text);
            if (last) {
                String message = buffer.toString();
                buffer.setLength(0);
                if (message.equals("READY|" + request)) ready.complete(null);
                else if (notificationOnly && message.startsWith("LEASE|" + request + "|")) {
                    if (leaseEvents.incrementAndGet() != 1) fail(new IllegalStateException("Duplicate lease event: " + request));
                    else lease.complete(message.substring(("LEASE|" + request + "|").length()));
                } else if (!notificationOnly && message.startsWith("DONE|" + request + "|")) result.complete(message);
                else fail(new IllegalStateException("Unexpected event: " + message));
            }
            socket.request(1);
            return null;
        }
        @Override public CompletionStage<?> onClose(WebSocket socket, int status, String reason) {
            if (!closing || status != WebSocket.NORMAL_CLOSURE)
                fail(new IllegalStateException("Unexpected close: " + status + " " + reason));
            else closed.complete(null);
            return null;
        }
        @Override public void onError(WebSocket socket, Throwable error) {
            fail(error);
        }
        private void fail(Throwable error) {
            ready.completeExceptionally(error);
            lease.completeExceptionally(error);
            result.completeExceptionally(error);
            closed.completeExceptionally(error);
        }
    }

    private static void close(WebSocket socket, Events listener) throws Exception {
        listener.closing = true;
        socket.sendClose(WebSocket.NORMAL_CLOSURE, "done").get(10, TimeUnit.SECONDS);
        listener.closed.get(10, TimeUnit.SECONDS);
    }

    public static void main(String[] args) throws Exception {
        String[] base = {args[0], args[1]};
        String realtime = args[6];
        int count = Integer.parseInt(args[2]), limit = Integer.parseInt(args[3]);
        long expectedWorkNanos = TimeUnit.MILLISECONDS.toNanos(Long.parseLong(args[5]));
        Path output = Path.of(args[4]);
        Files.createDirectories(output);
        ExecutorService clients = Executors.newFixedThreadPool(count);
        CompletionService<String> completions = new ExecutorCompletionService<>(clients);
        CompletableFuture<Void> ready = new CompletableFuture<>();
        AtomicInteger readyCount = new AtomicInteger();
        AtomicInteger workConnections = new AtomicInteger();
        CountDownLatch send = new CountDownLatch(1);
        ConcurrentLinkedQueue<WebSocket> sockets = new ConcurrentLinkedQueue<>();
        try {
            for (int i = 0; i < count; i++) {
                final int number = i;
                completions.submit(() -> {
                    // Request ID 생성
                    String id = String.format(Locale.ROOT, "req-%03d", number);
                    Events notification = new Events(id, true);
                    Events work = new Events(id, false);
                    WebSocket notificationSocket = null, workSocket = null;
                    try {
                        // HTTP 요청 전 별도 실시간 전송 인스턴스에 알림용 연결을 준비
                        notificationSocket = HTTP.newWebSocketBuilder().connectTimeout(Duration.ofSeconds(15))
                                .buildAsync(URI.create(realtime.replace("http://", "ws://") + "/events/" + id), notification)
                                .get(20, TimeUnit.SECONDS);
                        sockets.add(notificationSocket); // 연결될때까지 블로킹 
                        // 결과를 수신할때 까지 블로킹 CompletableFuture - 비동기로 수행.
                        // 실시간 서비스와 연결
                        notification.ready.get(20, TimeUnit.SECONDS);
                        if (readyCount.incrementAndGet() == count) ready.complete(null);
                        if (!send.await(60, TimeUnit.SECONDS)) throw new TimeoutException("client start");
                        
                        // 권한 발급 요청 시작 
                        long begin = System.nanoTime();
                        // 동일 호스트 시계를 사용하며 같은 ms인 경우 ZSET의 요청 ID 순서를 따른다.
                        long timestamp = System.currentTimeMillis();
                        var admission = request(base[number % 2] + "/admissions?request=" + id + "&time=" + timestamp, true);
                        if (admission.statusCode() != 201 && admission.statusCode() != 202)
                            throw new IllegalStateException("Admission " + admission.statusCode() + ": " + admission.body());
                        boolean queued = admission.statusCode() == 202;
                        if (queued && !admission.body().equals("QUEUED")) throw new IllegalStateException("Invalid queued response");
                        // 202 응답 전 알림이 도착해도 Future가 보관하므로 재조회 없이 처리한다.
                        String lease = queued ? notification.lease.get(600, TimeUnit.SECONDS) : admission.body();
                        String[] parts = lease.split("\\|", -1);
                        if (parts.length != 2 || !(parts[0].equals("1") || parts[0].equals("2")))
                            throw new IllegalStateException("Invalid lease " + lease);
                        int owner = Integer.parseInt(parts[0]);
                        // lease를 받은 후에만 소유 작업 인스턴스에 신규 작업용 연결을 연다.
                        workSocket = HTTP.newWebSocketBuilder().connectTimeout(Duration.ofSeconds(15))
                                .buildAsync(URI.create(base[owner - 1].replace("http://", "ws://") + "/work/" + id), work)
                                .get(20, TimeUnit.SECONDS);
                        sockets.add(workSocket);
                        // 작업 전달용 웹소켓 연결 완료 대기 
                        work.ready.get(20, TimeUnit.SECONDS);
                        workConnections.incrementAndGet();
                        workSocket.sendText(id + "|" + timestamp + "|" + parts[1], true).get(10, TimeUnit.SECONDS);
                        // 작업 결과 수신을 위한 블로킹
                        String[] done = work.result.get(60, TimeUnit.SECONDS).split("\\|", -1);
                        if (done.length != 6 || !done[0].equals("DONE") || !done[1].equals(id)
                                || !done[2].equals(parts[0]) || Long.parseLong(done[3]) <= 0
                                || Long.parseLong(done[4]) < expectedWorkNanos)
                            throw new IllegalStateException("Invalid result " + Arrays.toString(done));
                        if (notification.leaseEvents.get() != (queued ? 1 : 0))
                            throw new IllegalStateException("Invalid lease notification count: " + id);
                        close(workSocket, work);
                        close(notificationSocket, notification);
                        return String.join(",", id, Long.toString(timestamp), Integer.toString(number % 2 + 1),
                                done[2], Boolean.toString(queued), done[3], done[4], done[5],
                                Double.toString((System.nanoTime() - begin) / 1e6), Integer.toString(notification.leaseEvents.get()));
                    } catch (Exception error) { ready.completeExceptionally(error); throw error; }
                    finally {
                        if (workSocket != null) { workSocket.abort(); sockets.remove(workSocket); }
                        if (notificationSocket != null) { notificationSocket.abort(); sockets.remove(notificationSocket); }
                    }
                });
            }
            ready.get(60, TimeUnit.SECONDS);
            System.out.println("MS-001 READY: notification_websockets=" + readyCount.get() + " before admissions");
            for (String server : List.of(base[0], base[1], realtime)) {
                var response = request(server + "/reset", true);
                if (response.statusCode() != 200) throw new IllegalStateException("reset failed");
            }
            long start = System.nanoTime();
            send.countDown();
            List<String> rows = new ArrayList<>();
            // 요청 ID 순서로 기다리면 뒤쪽 요청의 실패가 앞쪽 대기에 가려질 수 있다.
            for (int i = 0; i < count; i++) {
                Future<String> finished = completions.poll(650, TimeUnit.SECONDS);
                if (finished == null) throw new TimeoutException("client completion");
                rows.add(finished.get());
            }
            rows.sort(Comparator.naturalOrder());
            double elapsed = (System.nanoTime() - start) / 1e6;
            List<String> csv = new ArrayList<>(List.of("request,time,initial_instance,owner,queued,units,work_ns,checksum,client_ms,lease_events"));
            csv.addAll(rows);
            Files.write(output.resolve("requests.csv"), csv);
            long units = rows.stream().mapToLong(row -> Long.parseLong(row.split(",")[5])).sum();
            List<String> summary = new ArrayList<>(List.of("makespan_ms=" + elapsed, "requests=" + count, "slots=" + limit,
                    "transport=separate-realtime-v1", "notification_websockets=" + readyCount.get(),
                    "work_websockets=" + workConnections.get()));
            for (int i = 0; i < 2; i++) {
                var response = request(base[i] + "/metrics", false);
                if (response.statusCode() != 200) throw new IllegalStateException("metrics failed");
                Properties properties = new Properties();
                properties.load(new java.io.StringReader(response.body()));
                if (!properties.getProperty("transport", "").equals("separate-realtime-v1"))
                    throw new IllegalStateException("Server transport mismatch");
                for (String field : List.of("active", "errors", "queue", "leases", "slots", "running"))
                    if (!properties.getProperty(field).equals("0"))
                        throw new IllegalStateException("instance " + (i + 1) + " " + field + "=" + properties.getProperty(field));
                for (String field : List.of("finished", "result_count"))
                    if (Integer.parseInt(properties.getProperty(field)) != count)
                        throw new IllegalStateException("incomplete " + field);
                if (Long.parseLong(properties.getProperty("units_total")) != units)
                    throw new IllegalStateException("client/server work totals differ");
                if (Integer.parseInt(properties.getProperty("max_active")) > limit
                        || Integer.parseInt(properties.getProperty("max_running")) > limit)
                    throw new IllegalStateException("slot limit exceeded");
                for (String field : properties.stringPropertyNames())
                    summary.add("instance" + (i + 1) + "." + field + "=" + properties.getProperty(field));
            }
            var response = request(realtime + "/metrics", false);
            if (response.statusCode() != 200) throw new IllegalStateException("realtime metrics failed");
            Properties realtimeMetrics = new Properties();
            realtimeMetrics.load(new java.io.StringReader(response.body()));
            long queued = rows.stream().filter(row -> row.split(",")[4].equals("true")).count();
            if (!realtimeMetrics.getProperty("transport", "").equals("separate-realtime-v1")
                    || !realtimeMetrics.getProperty("errors", "-").equals("0")
                    || Integer.parseInt(realtimeMetrics.getProperty("connections")) != count
                    || Long.parseLong(realtimeMetrics.getProperty("lease_notifications")) != queued
                    || workConnections.get() != count)
                throw new IllegalStateException("Realtime delivery or connection count mismatch");
            for (String field : realtimeMetrics.stringPropertyNames())
                summary.add("realtime." + field + "=" + realtimeMetrics.getProperty(field));
            Files.write(output.resolve("summary.properties"), summary);
            System.out.println("MS-001 PASS: requests=" + count + " slots=" + limit + " makespan_ms=" + elapsed);
        } finally {
            send.countDown();
            for (WebSocket socket : sockets) socket.abort();
            clients.shutdownNow();
            clients.awaitTermination(10, TimeUnit.SECONDS);
        }
    }
}

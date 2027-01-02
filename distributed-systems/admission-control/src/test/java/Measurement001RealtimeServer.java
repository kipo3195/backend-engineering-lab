import io.lettuce.core.RedisClient;
import io.lettuce.core.pubsub.RedisPubSubAdapter;
import io.lettuce.core.pubsub.StatefulRedisPubSubConnection;
import jakarta.servlet.http.HttpServlet;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;
import jakarta.websocket.*;
import jakarta.websocket.server.ServerContainer;
import jakarta.websocket.server.ServerEndpointConfig;
import org.apache.catalina.startup.Tomcat;
import org.apache.tomcat.websocket.server.WsSci;

import java.io.IOException;
import java.nio.file.*;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicInteger;

/** MS-001 실시간 전송 전용 인스턴스: Redis lease 알림을 클라이언트에게 전달한다. */
public final class Measurement001RealtimeServer {
    private final RedisClient redis;
    private final StatefulRedisPubSubConnection<String, String> subscription;
    private final ExecutorService notifications = Executors.newSingleThreadExecutor();
    private final ScheduledExecutorService sampler = Executors.newSingleThreadScheduledExecutor();
    private final ConcurrentMap<String, Session> sessions = new ConcurrentHashMap<>();
    private final ConcurrentLinkedQueue<Throwable> errors = new ConcurrentLinkedQueue<>();
    private final AtomicInteger connections = new AtomicInteger(), delivered = new AtomicInteger();
    private final Measurement001Server.ResourceMeter meter = new Measurement001Server.ResourceMeter();
    private volatile boolean ready;

    private Measurement001RealtimeServer(String uri, String namespace) {
        redis = RedisClient.create(uri);
        subscription = redis.connectPubSub();
        subscription.addListener(new RedisPubSubAdapter<>() {
            @Override public void message(String channel, String message) {
                // Redis 수신 스레드를 WebSocket 전송으로 막지 않는다.
                notifications.execute(() -> deliver(message));
            }
        });
        subscription.sync().subscribe(namespace + ":events");
        sampler.scheduleAtFixedRate(() -> {
            try { meter.sample(); } catch (Throwable error) { errors.add(error); }
        }, 0, 50, TimeUnit.MILLISECONDS);
    }

    private void deliver(String message) {
        String[] p = message.split("\\|", -1);
        if (p.length != 4 || !p[0].equals("LEASE")) {
            errors.add(new IllegalArgumentException("Unexpected realtime event: " + message));
            return;
        }
        Session session = sessions.get(p[1]);
        if (session == null) { errors.add(new IllegalStateException("No notification session: " + p[1])); return; }
        if (send(session, message)) delivered.incrementAndGet();
    }

    private boolean send(Session session, String message) {
        try {
            synchronized (session) {
                if (!session.isOpen()) throw new IOException("Notification session closed");
                session.getBasicRemote().sendText(message);
            }
            return true;
        } catch (Throwable error) { fail(session, error); return false; }
    }

    private void fail(Session session, Throwable error) {
        errors.add(error);
        try { session.close(new CloseReason(CloseReason.CloseCodes.UNEXPECTED_CONDITION, "notification failed")); }
        catch (IOException ignored) { }
    }

    private String metrics() throws IOException {
        Map<String, String> values = meter.snapshot();
        values.put("transport", "separate-realtime-v1");
        values.put("role", "realtime");
        values.put("errors", Integer.toString(errors.size()));
        values.put("sessions", Integer.toString(sessions.size()));
        values.put("connections", Integer.toString(connections.get()));
        values.put("lease_notifications", Integer.toString(delivered.get()));
        StringBuilder text = new StringBuilder();
        values.forEach((k, v) -> text.append(k).append('=').append(v).append('\n'));
        return text.toString();
    }

    private void serve(int port) throws Exception {
        Tomcat server = new Tomcat();
        Path base = Files.createTempDirectory("ms001-realtime-");
        server.setBaseDir(base.toString());
        server.setPort(port);
        server.getConnector().setProperty("maxThreads", "64");
        server.getConnector().setProperty("maxKeepAliveRequests", "-1");
        var context = server.addContext("", base.toString());
        context.setParentClassLoader(Measurement001RealtimeServer.class.getClassLoader());
        context.addServletContainerInitializer(new WsSci(), null);
        Tomcat.addServlet(context, "default", new org.apache.catalina.servlets.DefaultServlet());
        context.addServletMappingDecoded("/", "default");
        Tomcat.addServlet(context, "api", new HttpServlet() {
            @Override protected void service(HttpServletRequest request, HttpServletResponse response) throws IOException {
                try {
                    switch (request.getServletPath()) {
                        case "/health" -> {
                            if (!ready) response.setStatus(503);
                            response.getWriter().print(ready ? "READY" : "STARTING");
                        }
                        case "/reset" -> {
                            if (!request.getMethod().equals("POST")) { response.sendError(405); return; }
                            meter.reset();
                            response.getWriter().print("RESET");
                        }
                        case "/metrics" -> response.getWriter().print(metrics());
                        default -> response.sendError(404);
                    }
                } catch (Throwable error) { errors.add(error); response.sendError(500); }
            }
        });
        for (String path : List.of("/health", "/reset", "/metrics")) context.addServletMappingDecoded(path, "api");
        server.start();
        var container = (ServerContainer) context.getServletContext().getAttribute(ServerContainer.class.getName());
        var config = ServerEndpointConfig.Builder.create(Notifications.class, "/events/{request}").build();
        config.getUserProperties().put("server", this);
        container.addEndpoint(config);
        ready = true;
        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            sampler.shutdownNow();
            subscription.close();
            notifications.shutdownNow();
            try {
                sampler.awaitTermination(5, TimeUnit.SECONDS);
                notifications.awaitTermination(5, TimeUnit.SECONDS);
                server.stop();
                server.destroy();
            } catch (Exception error) { error.printStackTrace(); }
            redis.shutdown();
            try (var paths = Files.walk(base)) {
                for (Path path : paths.sorted(Comparator.reverseOrder()).toList()) Files.deleteIfExists(path);
            } catch (IOException error) { error.printStackTrace(); }
        }));
        System.out.println("READY realtime");
        server.getServer().await();
    }

    public static final class Notifications extends Endpoint {
        @Override public void onOpen(Session session, EndpointConfig config) {
            var server = (Measurement001RealtimeServer) config.getUserProperties().get("server");
            String request = session.getPathParameters().get("request");
            session.getUserProperties().put("server", server);
            session.getUserProperties().put("request", request);
            // 알림 대기는 작업 대기열 전체 시간을 포함한다. 클라이언트가 상한을 관리한다.
            session.setMaxIdleTimeout(0);
            if (server.sessions.putIfAbsent(request, session) != null) {
                server.fail(session, new IllegalStateException("Duplicate notification session: " + request));
                return;
            }
            server.connections.incrementAndGet();
            session.addMessageHandler(String.class, message ->
                    server.fail(session, new IllegalArgumentException("Notification socket is receive-only")));
            // 모든 알림 세션이 등록된 후 클라이언트가 HTTP 요청을 시작하게 한다.
            server.send(session, "READY|" + request);
        }
        @Override public void onClose(Session session, CloseReason reason) {
            var server = (Measurement001RealtimeServer) session.getUserProperties().get("server");
            if (server != null) server.sessions.remove((String) session.getUserProperties().get("request"), session);
        }
        @Override public void onError(Session session, Throwable error) {
            if (session == null) return;
            var server = (Measurement001RealtimeServer) session.getUserProperties().get("server");
            if (server != null) server.fail(session, error);
        }
    }

    public static void main(String[] args) throws Exception {
        new Measurement001RealtimeServer(args[0], args[1]).serve(Integer.parseInt(args[2]));
    }
}

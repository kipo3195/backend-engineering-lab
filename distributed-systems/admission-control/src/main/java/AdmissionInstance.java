import jakarta.servlet.http.HttpServlet;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;
import jakarta.websocket.Endpoint;
import jakarta.websocket.EndpointConfig;
import jakarta.websocket.Session;
import jakarta.websocket.server.ServerContainer;
import jakarta.websocket.server.ServerEndpointConfig;
import org.apache.catalina.startup.Tomcat;
import org.apache.tomcat.websocket.server.WsSci;

import java.io.IOException;
import java.net.URI;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.Comparator;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Consumer;

/** Verification fixture: one HTTP/WebSocket server and ten workers per instance. */
public final class AdmissionInstance implements AutoCloseable {
    private final String id;
    private final RedisAdmissionStore store;
    private final Tomcat server = new Tomcat();
    private final Path baseDirectory;
    private final ExecutorService workers = Executors.newFixedThreadPool(10);
    private final ExecutorService notifications = Executors.newSingleThreadExecutor();
    private final Map<String, Session> sessions = new ConcurrentHashMap<>();
    private final ConcurrentLinkedQueue<Throwable> failures = new ConcurrentLinkedQueue<>();
    private final AtomicInteger active = new AtomicInteger();
    private final AtomicInteger maxActive = new AtomicInteger();

    public AdmissionInstance(String id, RedisAdmissionStore store, Duration workTime,
                             Runnable beforeWork, Runnable beforeFinish,
                             Consumer<String> beforeAdmission, Consumer<String> afterAdmission) throws Exception {
        this(id, store, workTime, beforeWork, beforeFinish, beforeAdmission, afterAdmission, false);
    }

    public AdmissionInstance(String id, RedisAdmissionStore store, Duration workTime,
                             Runnable beforeWork, Runnable beforeFinish,
                             Consumer<String> beforeAdmission, Consumer<String> afterAdmission,
                             boolean admitOnReceivingInstance) throws Exception {
        this.id = id;
        this.store = store;
        baseDirectory = Files.createTempDirectory("admission-" + id + "-");
        server.setBaseDir(baseDirectory.toString());
        server.setHostname("127.0.0.1");
        server.setPort(0);
        server.getConnector().setProperty("address", "127.0.0.1");
        var context = server.addContext("", baseDirectory.toString());
        context.setParentClassLoader(AdmissionInstance.class.getClassLoader());
        context.addServletContainerInitializer(new WsSci(), null);
        Tomcat.addServlet(context, "default", new org.apache.catalina.servlets.DefaultServlet());
        context.addServletMappingDecoded("/", "default");

        // /admissions을 처리하는 Servlet 생성
        Tomcat.addServlet(context, "admissions", new HttpServlet() {
            @Override
            protected void doPost(HttpServletRequest request, HttpServletResponse response) throws IOException {
                // 짝수는 인스턴스 1, 홀수는 인스턴스 2
                String requestId = request.getParameter("request");
                try {
                    long syncTime = Long.parseLong(request.getParameter("syncTime"));
                    // TC별로 등록 순서를 고정하거나 모든 요청을 함께 출발시킨다.
                    beforeAdmission.accept(requestId);

                    String lease;
                    try {
                        // lua script 실행
                        // 최초 5개 이하의 요청인 경우 grate를 통해 권한 할당
                        lease = admitOnReceivingInstance
                                ? store.admit(requestId, syncTime, id) : store.admit(requestId, syncTime);
                    } finally {
                        afterAdmission.accept(requestId);
                    }
                    response.setStatus(lease.equals("QUEUED") ? 202 : 201);
                    response.getWriter().write(lease);
                } catch (Exception failure) {
                    failures.add(failure);
                    response.sendError(500);
                }
            }
        });
        context.addServletMappingDecoded("/admissions", "admissions");
        Tomcat.addServlet(context, "tasks", new HttpServlet() {
            @Override
            protected void doPost(HttpServletRequest request, HttpServletResponse response) throws IOException {
                String requestId = request.getParameter("request");
                String lease = request.getParameter("lease");
                try {
                    if (!store.start(requestId, id, lease).equals("STARTED")) {
                        response.sendError(409);
                        return;
                    }
                    workers.execute(() -> {
                        int current = active.incrementAndGet();
                        maxActive.accumulateAndGet(current, Math::max); // 현재의 maxActive와 현재 current중 Max, 별도로 반환값을 변수에 할당하지 않아도 maxActive 자체가 갱신
                        try {
                            beforeWork.run();
                            TimeUnit.MILLISECONDS.sleep(workTime.toMillis());
                            beforeFinish.run();
                            // Actual work has ended before its slot can be offered again.
                        } catch (Throwable failure) {
                            failures.add(failure);
                            return;
                        } finally {
                            active.decrementAndGet(); // 작업 완료후 감소 
                        }
                        try {
                            if (!store.finish(requestId, id, lease).equals("FINISHED")) {
                                throw new IllegalStateException("Cannot finish " + requestId);
                            }
                        } catch (Throwable failure) {
                            failures.add(failure);
                        }
                    });
                    response.setStatus(202);
                } catch (Exception failure) {
                    failures.add(failure);
                    response.sendError(500);
                }
            }
        });
        context.addServletMappingDecoded("/tasks", "tasks");
        server.start();
        var container = (ServerContainer) context.getServletContext()
                .getAttribute(ServerContainer.class.getName());
        var config = ServerEndpointConfig.Builder.create(Notifications.class, "/events/{request}").build();
        config.getUserProperties().put("instance", this);
        container.addEndpoint(config);
        store.subscribe(message -> notifications.execute(() -> {
            String[] parts = message.split("\\|");
            send(sessions.get(parts[1]), message);
        }));
    }

    public URI http(String path) {
        return URI.create("http://127.0.0.1:" + server.getConnector().getLocalPort() + path);
    }

    public URI websocket(String request) {
        return URI.create("ws://127.0.0.1:" + server.getConnector().getLocalPort() + "/events/" + request);
    }

    public int maxActive() { return maxActive.get(); }
    public int active() { return active.get(); }
    public ConcurrentLinkedQueue<Throwable> failures() { return failures; }

    private void send(Session session, String message) {
        if (session == null) return;
        try {
            synchronized (session) {
                if (session.isOpen()) session.getBasicRemote().sendText(message);
            }
        } catch (IOException failure) {
            failures.add(failure);
        }
    }

    public static final class Notifications extends Endpoint {
        @Override // 소켓 연결시 정보를 저장하는 공간인거같은데 
        public void onOpen(Session session, EndpointConfig config) {
            var instance = (AdmissionInstance) config.getUserProperties().get("instance");
            session.getUserProperties().put("instance", instance);
            String request = session.getPathParameters().get("request");
            instance.sessions.put(request, session);
            // Covers a lease granted before the WebSocket subscription was established.
            String lease = instance.store.lease(request);
            if (lease != null) instance.send(session, "LEASE|" + request + "|" + lease);
        }

        @Override
        public void onError(Session session, Throwable failure) {
            // Transport errors are also surfaced to the test, not just logged by Tomcat.
            if (session != null) {
                var instance = (AdmissionInstance) session.getUserProperties().get("instance");
                if (instance != null) instance.failures.add(failure);
            }
        }
    }

    @Override
    public void close() throws Exception {
        workers.shutdownNow();
        workers.awaitTermination(5, TimeUnit.SECONDS);
        server.stop();
        server.destroy();
        notifications.shutdownNow();
        notifications.awaitTermination(5, TimeUnit.SECONDS);
        try (var paths = Files.walk(baseDirectory)) {
            for (Path path : paths.sorted(Comparator.reverseOrder()).toList()) Files.deleteIfExists(path);
        }
    }
}

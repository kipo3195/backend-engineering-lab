import java.time.Duration;
import java.util.concurrent.TimeUnit;

/** TC-003이 실제로 종료하고 새로운 PID로 재기동하는 검증용 프로세스. */
public final class LifecycleInstanceProcess {
    public static void main(String[] args) throws Exception {
        String uri = args[0], namespace = args[1], id = args[2];
        try (var store = new RedisAdmissionStore(uri, namespace, true)) {
            if (id.equals("monitor")) {
                store.control("monitor-pid", Long.toString(ProcessHandle.current().pid()));
                while (!"1".equals(store.control("stop-monitor"))) {
                    TimeUnit.SECONDS.sleep(3);
                    store.lifecycle("MONITOR", "1");
                    store.lifecycle("MONITOR", "2");
                }
                return;
            }
            String pid = Long.toString(ProcessHandle.current().pid());
            store.lifecycle("BOOT", id);
            // HTTP는 응답을 유지하지만 Worker와 heartbeat 갱신은 장애 주입 시 멈춘다.
            Runnable freezeWorker = () -> {
                try {
                    while (store.control("frozen-" + id) != null) TimeUnit.MILLISECONDS.sleep(20);
                } catch (InterruptedException failure) {
                    Thread.currentThread().interrupt();
                    throw new IllegalStateException(failure);
                }
            };
            try (var instance = new AdmissionInstance(id, store, Duration.ofSeconds(5),
                    freezeWorker, freezeWorker, request -> {}, request -> {}, true)) {
                boolean recovering = Boolean.parseBoolean(args[3]);
                if (!recovering) store.lifecycle("RECOVER", id);
                store.control("endpoint-" + id, instance.http("").toString());
                store.control("ready-" + id, pid);
                long heartbeatAt = System.nanoTime();
                while (!pid.equals(store.control("stop-" + id))) {
                    if (recovering && pid.equals(store.control("recover-" + id))) {
                        if (!store.lifecycle("RECOVER", id).equals("ACTIVE")) {
                            throw new IllegalStateException("Recovery failed");
                        }
                        recovering = false;
                        heartbeatAt = System.nanoTime();
                    }
                    if (System.nanoTime() - heartbeatAt >= TimeUnit.SECONDS.toNanos(3)) {
                        store.lifecycle("HEARTBEAT", id);
                        heartbeatAt = System.nanoTime();
                    }
                    // Redis 실행 수와 별개로 실제 Worker 최대 동시 실행 수를 PID별로 수집한다.
                    store.metric("max-" + id + "-" + pid, instance.maxActive());
                    store.metric("errors-" + id + "-" + pid, instance.failures().size());
                    TimeUnit.MILLISECONDS.sleep(25);
                }
            }
        }
    }
}

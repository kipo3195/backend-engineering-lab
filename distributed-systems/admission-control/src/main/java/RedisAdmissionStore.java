import io.lettuce.core.RedisClient;
import io.lettuce.core.ScriptOutputType;
import io.lettuce.core.api.StatefulRedisConnection;
import io.lettuce.core.pubsub.RedisPubSubAdapter;
import io.lettuce.core.pubsub.StatefulRedisPubSubConnection;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.function.Consumer;

/** Each instance owns a separate Redis connection; no Java lock coordinates admission. */
public final class RedisAdmissionStore implements AutoCloseable {
    private final RedisClient client;
    private final StatefulRedisConnection<String, String> connection;
    private final StatefulRedisPubSubConnection<String, String> events;
    private final String[] keys;
    private final String script;

    public RedisAdmissionStore(String uri, String namespace) throws IOException {
        this(uri, namespace, false);
    }

    public RedisAdmissionStore(String uri, String namespace, boolean lifecycle) throws IOException {
        String resource = lifecycle ? "/lifecycle-admission.lua" : "/admission.lua";
        try (var input = RedisAdmissionStore.class.getResourceAsStream(resource)) {
            if (input == null) throw new IOException(resource + " missing");
            script = new String(input.readAllBytes(), StandardCharsets.UTF_8);
        }
        String[] baseKeys = new String[]{namespace + ":slots", namespace + ":leases", namespace + ":queue",
                namespace + ":scores", namespace + ":states", namespace + ":running",
                namespace + ":audit", namespace + ":events"};
        keys = lifecycle ? java.util.stream.Stream.concat(java.util.Arrays.stream(baseKeys),
                java.util.stream.Stream.of(namespace + ":instances", namespace + ":heartbeat:1",
                        namespace + ":heartbeat:2", namespace + ":control", namespace + ":metrics"))
                .toArray(String[]::new) : baseKeys;
        client = RedisClient.create(uri);
        connection = client.connect();
        events = client.connectPubSub();
    }

    public void subscribe(Consumer<String> listener) {
        events.addListener(new RedisPubSubAdapter<>() {
            @Override
            public void message(String channel, String message) {
                listener.accept(message);
            }
        });
        events.sync().subscribe(keys[7]);
    }

    public String admit(String request, long syncTime) {
        // Long.toString(syncTime)
        return transition("ADMIT", request, "-", UUID.randomUUID().toString(), Long.toString(syncTime));
    }

    public String admit(String request, long syncTime, String instance) {
        return transition("ADMIT", request, instance, UUID.randomUUID().toString(), Long.toString(syncTime));
    }

    public String start(String request, String instance, String lease) {
        return transition("START", request, instance, lease, "0");
    }

    public String finish(String request, String instance, String lease) {
        return transition("FINISH", request, instance, lease, "0");
    }

    private String transition(String... args) {
        return connection.sync().eval(script, ScriptOutputType.VALUE, keys, args);
    }

    public String lease(String request) { return connection.sync().hget(keys[1], request); }
    public Map<String, String> slots() { return connection.sync().hgetall(keys[0]); }
    public Map<String, String> leases() { return connection.sync().hgetall(keys[1]); }
    public List<String> queue() { return connection.sync().zrange(keys[2], 0, -1); }
    public Map<String, String> states() { return connection.sync().hgetall(keys[4]); }
    public Map<String, String> running() { return connection.sync().hgetall(keys[5]); }
    public List<String> audit() { return connection.sync().lrange(keys[6], 0, -1); }

    // TC-003의 제어·관찰 정보도 실행별 이름 공간에 격리한다.
    public String lifecycle(String action, String instance) {
        return transition(action, "-", instance, Long.toString(ProcessHandle.current().pid()), "0");
    }
    public Map<String, String> instances() { return connection.sync().hgetall(keys[8]); }
    public Map<String, String> metrics() { return connection.sync().hgetall(keys[12]); }
    public void metric(String field, int value) {
        connection.sync().hset(keys[12], field, Integer.toString(value));
    }
    public String control(String field) { return connection.sync().hget(keys[11], field); }
    public void control(String field, String value) { connection.sync().hset(keys[11], field, value); }

    /** Deletes only this run's UUID namespace, never FLUSHDB. Call after both instances stop. */
    public void cleanup() { connection.sync().del(keys); }

    @Override
    public void close() {
        events.close();
        connection.close();
        client.shutdown();
    }
}

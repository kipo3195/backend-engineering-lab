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
        try (var input = RedisAdmissionStore.class.getResourceAsStream("/admission.lua")) {
            if (input == null) throw new IOException("admission.lua missing");
            script = new String(input.readAllBytes(), StandardCharsets.UTF_8);
        }
        keys = new String[]{namespace + ":slots", namespace + ":leases", namespace + ":queue",
                namespace + ":scores", namespace + ":states", namespace + ":running",
                namespace + ":audit", namespace + ":events"};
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

    /** Deletes only this run's UUID namespace, never FLUSHDB. Call after both instances stop. */
    public void cleanup() { connection.sync().del(keys); }

    @Override
    public void close() {
        events.close();
        connection.close();
        client.shutdown();
    }
}

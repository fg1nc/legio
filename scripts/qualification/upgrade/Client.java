import io.fginc.legio.api.Compute.Aggregate;
import io.fginc.legio.api.Compute.Destination;
import io.fginc.legio.api.Compute.Mutation;
import io.fginc.legio.api.Compute.Processor;
import io.fginc.legio.api.Compute.Query;
import io.fginc.legio.api.Compute.Target;
import io.fginc.legio.api.Compute.Task;
import io.fginc.legio.nuntius.Nuntius;
import java.net.URI;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.stream.Stream;

/**
 * What an application built with the published Nuntius client does, against servers of any version. The
 * same class file runs with the JARs of both versions.
 *
 * <p>Arguments: server URLs separated by commas, tag, working directory, JAR of the application. The
 * token comes from {@code TOKEN}. Prints {@code @@operation<TAB>ok} or what went wrong, then {@code @@}.
 */
final class Client {
    interface Call {
        Object run() throws Exception;
    }

    private Client() {}

    public static void main(String[] args) throws Exception {
        var servers = Stream.of(args[0].split(",")).map(URI::create).toList();
        String tag = args[1];
        Path dir = Path.of(args[2]);
        try (var client = Nuntius.connect(servers, System.getenv("TOKEN"))) {
            maps(client, tag);
            structures(client, tag);
            sessions(client, tag);
            compute(client, tag, Path.of(args[3]));
            files(client, tag, dir);
            check(
                    "observation",
                    3,
                    () -> client.observe().clusterInfo().members().size());
            check("identifiers", false, () -> client.nextId().equals(client.nextId()));
        }
        System.out.println("@@");
    }

    static void check(String operation, Object expected, Call call) {
        String outcome;
        try {
            Object actual = call.run();
            outcome = Objects.equals(expected, actual) ? "ok" : "wrong: expected " + expected + " got " + actual;
        } catch (Throwable failure) {
            outcome = failure.getClass().getSimpleName() + ": " + failure.getMessage();
        }
        System.out.println("@@" + operation + "\t" + outcome.replace('\n', ' '));
    }

    private static void maps(Nuntius client, String tag) {
        var map = client.map("orders");
        String key = tag + "-";
        check("map put", null, () -> map.put(key + 1, "a"));
        check("map get", "a", () -> map.get(key + 1));
        check("map put with a time to live", "a", () -> map.put(key + 1, "b", Duration.ofHours(1)));
        check(
                "map putIfAbsent",
                "false true",
                () -> map.putIfAbsent(key + 1, "c") + " " + map.putIfAbsent(key + 2, "c"));
        check("map replace", true, () -> map.replace(key + 1, "d"));
        check(
                "map compare and set",
                "false true",
                () -> map.replace(key + 1, "x", "e") + " " + map.replace(key + 1, "d", "e"));
        check("map putAll, getAll", Map.of(key + 1, "e", key + 3, "é ;\t\n"), () -> {
            map.putAll(Map.of(key + 3, "é ;\t\n"));
            return map.getAll(Set.of(key + 1, key + 3, key + "none"));
        });
        check("map page", true, () -> {
            String cursor = null;
            var seen = new java.util.HashSet<String>();
            do {
                var page = map.page(cursor, 8);
                if (page.items().stream().anyMatch(e -> e.getKey().equals(key + 1) && e.getValue().equals("e"))) {
                    return true;
                }
                cursor = page.next();
            } while (cursor != null && seen.add(cursor));
            return false;
        });
        check("map remove", "e true", () -> map.remove(key + 1) + " " + map.remove(key + 2, "c"));
        check(
                "map removeAll",
                1,
                () -> map.removeAll(Set.of(key + 3, key + "none")).size());
        check("map without a key", null, () -> map.get(key + 1));
        check("map watch", "hello", () -> {
            try (var feed = client.watch("orders", key + "watched")) {
                map.put(key + "watched", "hello");
                for (int i = 0; i < 250; i++) {
                    var event = feed.poll();
                    if (event != null) return event.value();
                    Thread.sleep(20);
                }
                return "no event";
            }
        });
    }

    private static void structures(Nuntius client, String tag) {
        var queue = client.queue("queue-" + tag, 100);
        check(
                "queue",
                "true 1 a a null",
                () -> queue.offer("a") + " " + queue.size() + " " + queue.peek() + " "
                        + queue.poll(Duration.ofSeconds(5)) + " " + queue.poll());
        check("topic", "m1 m2", () -> {
            var topic = client.topic("topic-" + tag, 100);
            topic.publish("m1");
            topic.publish("m2");
            var seen = new java.util.StringJoiner(" ");
            try (var feed = topic.subscribe(0)) {
                for (int i = 0; i < 250 && seen.toString().length() < 5; i++) {
                    var event = feed.poll();
                    if (event != null) seen.add(event.value());
                    else Thread.sleep(20);
                }
            }
            return seen.toString();
        });
        check(
                "counter",
                "3 2",
                () -> client.counter("counter-" + tag).addAndGet(3) + " "
                        + client.counter("counter-" + tag).decrementAndGet());
        check("set", "true [a] true []", () -> {
            var set = client.crdtSet("set-" + tag);
            return set.add("a") + " " + set.values() + " " + set.remove("a") + " " + set.values();
        });
        check("replicated map", "null v 1 v", () -> {
            var map = client.replicatedMap("replicated-" + tag);
            return map.put("k", "v") + " " + map.get("k") + " " + map.size() + " " + map.remove("k");
        });
    }

    private static void sessions(Nuntius client, String tag) {
        check("CP lock", "true true 0 false", () -> {
            try (var one = client.openSession(Duration.ofSeconds(30));
                    var two = client.openSession(Duration.ofSeconds(30))) {
                String lock = "lock-" + tag;
                boolean granted = one.tryLock(lock, Duration.ofSeconds(5)) > 0;
                boolean held = two.isLocked(lock);
                long refused = two.tryLock(lock, Duration.ofMillis(100));
                one.unlock(lock);
                one.renew();
                return granted + " " + held + " " + refused + " " + two.isLocked(lock);
            }
        });
        check("CP semaphore", "true true 1 false 4", () -> {
            try (var session = client.openSession(Duration.ofSeconds(30))) {
                String slots = "slots-" + tag;
                return session.initSemaphore(slots, 4) + " " + session.tryAcquire(slots, 3, Duration.ZERO) + " "
                        + session.availablePermits(slots) + " " + session.tryAcquire(slots, 2, Duration.ofMillis(100))
                        + " "
                        + free(session, slots);
            }
        });
        check("CP atomic long", "5 5 true 9", () -> {
            try (var session = client.openSession(Duration.ofSeconds(30))) {
                String name = "long-" + tag;
                return session.addAndGet(name, 5) + " " + session.getAndAdd(name, 1) + " "
                        + session.compareAndSet(name, 6, 9) + " " + session.get(name);
            }
        });
        check("CP map", "null v 1 [k] true v2", () -> {
            try (var session = client.openSession(Duration.ofSeconds(30))) {
                String name = "cpmap-" + tag;
                return session.mapPut(name, "k", "v") + " " + session.mapGet(name, "k") + " " + session.mapSize(name)
                        + " "
                        + session.mapKeys(name) + " " + session.mapCompareAndSet(name, "k", "v", "v2") + " "
                        + session.mapRemove(name, "k");
            }
        });
    }

    private static int free(io.fginc.legio.api.Coordination session, String slots) throws Exception {
        session.release(slots, 3);
        return session.availablePermits(slots);
    }

    private static void compute(Nuntius client, String tag, Path jar) {
        String app = "app-" + tag;
        var task = new Task(app, "app.Tick");
        check("deploy", true, () -> client.admin().deploy(app, jar));
        check(
                "task on every server",
                3L,
                () -> client.compute().execute(task, new Destination(Target.ALL, null, null, null)).stream()
                        .map(answer -> answer.value())
                        .distinct()
                        .count());
        check("job", "true SUCCEEDED", () -> {
            boolean created = client.compute().submit("job-" + tag, task);
            String state = "";
            for (int i = 0; i < 500 && !state.equals("SUCCEEDED") && !state.equals("FAILED"); i++) {
                Thread.sleep(20);
                state = String.valueOf(client.compute().job("job-" + tag).state());
            }
            return created + " " + state;
        });
        check(
                "cron schedule",
                "true true",
                () -> client.compute().schedule("cron-" + tag, "0 3 * * *", task) + " "
                        + client.compute().removeJob("cron-" + tag));
        check("processor", "a!", () -> {
            client.map("orders").put(tag + "-p", "a");
            client.compute().executeOnKey("orders", tag + "-p", new Processor(Mutation.APPEND, "!"));
            return client.map("orders").remove(tag + "-p");
        });
        check("query", 2L, () -> {
            client.map("query-" + tag).putAll(Map.of("1", "Lyon", "2", "Paris", "3", "Lyon"));
            return client
                    .compute()
                    .query(new Query("query-" + tag, "this = 'Lyon'", List.of(), null, null, null), null, 10)
                    .rows()
                    .stream()
                    .count();
        });
        check(
                "aggregate",
                2,
                () -> client.compute()
                        .query(new Query("query-" + tag, "*", List.of(), Aggregate.COUNT, null, "this"), null, 10)
                        .rows()
                        .size());
    }

    private static void files(Nuntius client, String tag, Path dir) {
        check("file", -1L, () -> {
            Path sent = Files.write(dir.resolve("sent-" + tag), new byte[2 << 20]);
            Path received = dir.resolve("received-" + tag);
            Files.deleteIfExists(received);
            client.files("reports").upload("/" + tag + ".bin", sent);
            client.files("reports").download("/" + tag + ".bin", received);
            return Files.mismatch(sent, received);
        });
    }
}

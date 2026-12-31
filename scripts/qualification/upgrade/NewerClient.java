import io.fginc.legio.api.Capabilities;
import io.fginc.legio.api.Compute.Mutation;
import io.fginc.legio.api.Compute.Processor;
import io.fginc.legio.api.Compute.Task;
import io.fginc.legio.api.MapPredicate;
import io.fginc.legio.api.Schedule;
import io.fginc.legio.api.UnsupportedCapabilityException;
import io.fginc.legio.nuntius.Nuntius;
import java.net.URI;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Stream;

/**
 * One operation for each name of {@link Capabilities#CURRENT}, against servers that may be older. Each
 * must answer right, or throw {@link UnsupportedCapabilityException} and change nothing.
 *
 * <p>Arguments: server URLs, tag, deployed application. The token comes from {@code TOKEN}. Prints
 * {@code @@capability<TAB>ok}, {@code unsupported} or what went wrong, then {@code @@}.
 */
final class NewerClient {
    private static final Duration HOUR = Duration.ofHours(1);

    private NewerClient() {}

    public static void main(String[] args) throws Exception {
        var servers = Stream.of(args[0].split(",")).map(URI::create).toList();
        try (var client = Nuntius.connect(servers, System.getenv("TOKEN"))) {
            System.out.println("@@announced\t" + client.capabilities().size() + " of " + Capabilities.CURRENT.size());
            var calls = calls(client, args[1], new Task(args[2], "app.Tick"));
            for (String capability : new java.util.TreeSet<>(Capabilities.CURRENT)) {
                var call = calls.get(capability);
                System.out.println(
                        "@@" + capability + "\t" + (call == null ? "not covered" : outcome(capability, call)));
            }
            System.out.println("@@map after the refusals\t"
                    + new TreeMap<>(client.map("orders")
                            .getAll(java.util.Set.of(args[1] + "-kept", args[1] + "-absent", args[1] + "-idle"))));
        }
        System.out.println("@@");
    }

    private static String outcome(String capability, Client.Call call) {
        try {
            Object answer = call.run();
            return Boolean.TRUE.equals(answer) ? "ok" : "wrong: " + answer;
        } catch (UnsupportedCapabilityException missing) {
            return missing.capability().equals(capability) ? "unsupported" : "wrong name: " + missing;
        } catch (Throwable failure) {
            return failure.toString().replace('\n', ' ');
        }
    }

    interface Listening {
        AutoCloseable to(AtomicInteger seen) throws Exception;
    }

    /** True when the listener hears {@code change} once. */
    private static Object heard(Listening listening, Client.Call change) throws Exception {
        var seen = new AtomicInteger();
        try (var registration = listening.to(seen)) {
            change.run();
            for (int i = 0; i < 250 && seen.get() == 0; i++) Thread.sleep(20);
        }
        return seen.get() == 1 ? true : seen.get() + " events";
    }

    private static Map<String, Client.Call> calls(Nuntius client, String tag, Task task) {
        var map = client.map("orders");
        String kept = tag + "-kept";
        map.put(kept, "v");
        var calls = new TreeMap<String, Client.Call>();
        calls.put(Capabilities.MAP_PUT_IF_ABSENT_TTL, () -> map.putIfAbsent(tag + "-absent", "v", HOUR));
        calls.put(Capabilities.MAP_SET_TTL, () -> map.setTtl(kept, HOUR));
        calls.put(Capabilities.MAP_MAX_IDLE, () -> map.put(tag + "-idle", "v", HOUR, HOUR) == null);
        calls.put(
                Capabilities.MAP_ENTRY_LISTENER,
                () -> heard(
                        seen -> map.addEntryListener(kept, event -> seen.incrementAndGet(), true),
                        () -> map.put(kept, "v")));
        var rates = client.replicatedMap("newer-" + tag);
        calls.put(
                Capabilities.REPLICATED_ENTRY_LISTENER,
                () -> heard(
                        seen -> rates.addEntryListener(event -> seen.incrementAndGet(), true),
                        () -> rates.put("k", "v")));
        var queue = client.queue("heard-" + tag, 10);
        calls.put(
                Capabilities.QUEUE_ITEM_LISTENER,
                () -> heard(
                        seen -> queue.addItemListener(event -> seen.incrementAndGet(), true), () -> queue.offer("e")));
        var set = client.crdtSet("heard-" + tag);
        calls.put(
                Capabilities.SET_ITEM_LISTENER,
                () -> heard(seen -> set.addItemListener(event -> seen.incrementAndGet(), true), () -> set.add("e")));
        calls.put(Capabilities.MAP_REMOVE_ALL_PREDICATE, () -> {
            var removed = client.map("removed-" + tag);
            removed.putAll(Map.of("a", "1", "b", "2"));
            return removed.removeAll(new MapPredicate("this = '1'")) == 1;
        });
        calls.put(Capabilities.MAP_EXECUTE_ON_ENTRIES, () -> {
            var changed = client.map("changed-" + tag);
            changed.putAll(Map.of("a", "1", "b", "2"));
            return changed.executeOnEntries(new Processor(Mutation.APPEND, "!"), new MapPredicate("this = '1'")) == 1
                    && changed.get("a").equals("1!")
                    && changed.get("b").equals("2");
        });
        calls.put(
                Capabilities.QUEUE_OFFER_WAIT,
                () -> client.queue("newer-" + tag, 10).offer("e", Duration.ofSeconds(1)));
        calls.put(Capabilities.SET_CONTAINS, () -> {
            client.crdtSet("contains-" + tag).add("e");
            return client.crdtSet("contains-" + tag).contains("e");
        });
        calls.put(Capabilities.SET_SIZE, () -> {
            client.crdtSet("size-" + tag).add("e");
            return client.crdtSet("size-" + tag).size() == 1;
        });
        calls.put(
                Capabilities.COUNTER_SESSION,
                () -> client.counter("newer-" + tag).session().addAndGet(2) == 2);
        calls.put(
                Capabilities.MULTIMAP,
                () -> client.multiMap("newer-" + tag).add("k", "v")
                        && client.multiMap("newer-" + tag).values("k").equals(List.of("v")));
        calls.put(Capabilities.CP_SEMAPHORE_PERMITS, () -> {
            try (var session = client.openSession(Duration.ofSeconds(30))) {
                String slots = "newer-slots-" + tag;
                session.initSemaphore(slots, 2);
                session.increasePermits(slots, 1);
                int drained = session.drainPermits(slots);
                session.release(slots, drained);
                return drained == 3 ? true : drained + " drained";
            }
        });
        calls.put(Capabilities.ATOMIC_REFERENCE, () -> {
            var reference = client.atomicReference("newer-" + tag);
            reference.set("a");
            return reference.compareAndSet("a", "b") && reference.get().equals("b");
        });
        calls.put(
                Capabilities.TOPIC_PUBLISH_ALL,
                () -> client.topic("newer-" + tag, 10).publishAll(List.of("a", "b")) >= 0);
        calls.put(Capabilities.SCHEDULE, () -> {
            var compute = client.compute();
            boolean created = compute.schedule("rate-" + tag, Schedule.fixedRate(Duration.ofSeconds(1)), task);
            for (int i = 0; i < 250 && compute.runs("rate-" + tag).isEmpty(); i++) Thread.sleep(20);
            return created && !compute.runs("rate-" + tag).isEmpty() && compute.removeJob("rate-" + tag);
        });
        calls.put(Capabilities.SCHEDULE_RUNS, () -> {
            client.compute().schedule("cron-" + tag, "0 3 1 1 *", task);
            return client.compute().runs("cron-" + tag).isEmpty()
                    && client.compute().removeJob("cron-" + tag);
        });
        calls.put(Capabilities.RINGBUFFER, () -> {
            var ring = client.ringBuffer("newer-" + tag, 10);
            ring.add("a");
            return ring.bounds().size() == 1;
        });
        return calls;
    }
}

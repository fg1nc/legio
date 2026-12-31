import app.Tick;
import io.fginc.legio.LegioNode;
import io.fginc.legio.api.LegioRingBuffer;
import io.fginc.legio.api.Schedule;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;

/** The commands of {@link Member} that only the new version has: compiled and loaded with it alone. */
final class Newer {
    private Newer() {}

    static void run(LegioNode node, String[] command) throws Exception {
        String tag = command.length > 1 ? command[1] : "new";
        switch (command[0]) {
            // Journaled by Raft: what a member of the published version cannot read back.
            case "new-reference" ->
                each("atomic reference", () -> {
                    node.atomicReference("reference-" + tag).set("first");
                    return node.atomicReference("reference-" + tag).get();
                });
            case "new-reference-clear" ->
                each("atomic reference", () -> {
                    node.atomicReference("reference-" + tag).set(null);
                    return node.atomicReference("reference-" + tag).get();
                });
            case "new-semaphore" ->
                each("semaphore permits", () -> {
                    var semaphore = node.cp().semaphore("permits-" + tag);
                    semaphore.init(3);
                    semaphore.increasePermits(4);
                    semaphore.reducePermits(1);
                    int drained = semaphore.drainPermits();
                    semaphore.release(drained);
                    return drained + " drained, " + semaphore.availablePermits() + " free";
                });
            case "new-lock" ->
                each("lock inspection", () -> {
                    var lock = node.cp().lock("inspected-" + tag);
                    lock.lockInterruptibly();
                    try {
                        return lock.isLockedByCurrentThread() + " " + lock.getLockCount() + " " + (lock.getFence() > 0);
                    } finally {
                        lock.unlock();
                    }
                });
            case "new-maps" -> maps(node, tag);
            case "new-structures" -> structures(node, tag);
            default -> throw new IllegalArgumentException(command[0]);
        }
    }

    /** Each on enough keys for every member to own some. The entries keep their two limits. */
    private static void maps(LegioNode node, String tag) {
        var map = node.<String, String>memberMap("results-newer-" + tag);
        each(
                "map put with a maximum idle time",
                () -> all(i -> {
                    map.put("k" + i, "v" + i, Duration.ofHours(1), Duration.ofHours(1));
                    return ("v" + i).equals(map.get("k" + i));
                }));
        each("map setTtl", () -> all(i -> map.setTtl("k" + i, Duration.ofHours(2))));
        each("map listener on a key", () -> {
            var seen = new AtomicInteger();
            try (var registration = map.addEntryListener("k1", event -> seen.incrementAndGet(), true)) {
                map.set("k1", "w");
                map.set("k2", "w");
                for (int i = 0; i < 100 && seen.get() == 0; i++) Thread.sleep(20);
            }
            return seen.get();
        });
        each("map removeAll with a predicate", () -> map.removeAll((key, value) -> value.equals("w")));
    }

    private static void structures(LegioNode node, String tag) {
        each(
                "multimap",
                () -> all(i -> node.multiMap("multi-" + tag).add("k" + i, "v")
                        && node.multiMap("multi-" + tag).count("k" + i) == 1));
        each("ring buffer", () -> {
            LegioRingBuffer<String> ring = node.ringBuffer("ring-" + tag, 100);
            for (int i = 0; i < 31; i++) ring.add("e" + i);
            return ring.bounds().size();
        });
        each("schedule at a fixed rate", () -> {
            node.jobs().schedule("rate-" + tag, Schedule.fixedRate(Duration.ofSeconds(1)), new Tick());
            Thread.sleep(3_500);
            var runs = node.jobs().runs("rate-" + tag);
            node.jobs().remove("rate-" + tag);
            return runs.size() >= 2 && runs.stream().allMatch(run -> run.error() == null) ? "runs" : runs.toString();
        });
        each("topic publishAll", () -> node.topic("batch-" + tag, 100).publishAll(List.of("a", "b", "c")));
        each("counter session", () -> node.counter("session-" + tag).session().addAndGet(3));
    }

    interface Key {
        boolean test(int i) throws Exception;
    }

    /** Stops at the second failure: each may last as long as operationTimeout. */
    private static String all(Key key) throws Exception {
        int right = 0;
        Exception first = null;
        for (int i = 0; i < 31; i++) {
            try {
                if (key.test(i)) right++;
            } catch (Exception failure) {
                if (first != null) throw new IllegalStateException(right + " right of the first " + (i + 1), first);
                first = failure;
            }
        }
        if (first != null) throw new IllegalStateException(right + " of 31", first);
        return right + " of 31";
    }

    private static void each(String name, Member.Action action) {
        Member.say(name, Member.attempt(action));
    }
}

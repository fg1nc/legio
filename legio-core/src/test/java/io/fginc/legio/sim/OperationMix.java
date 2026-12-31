package io.fginc.legio.sim;

import io.fginc.legio.EntryPredicate;
import io.fginc.legio.LegioMap;
import io.fginc.legio.api.LegioException;
import java.time.Duration;
import java.util.HashMap;
import java.util.Map;
import java.util.Random;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

/** A member that keeps changing the map {@code m} with every kind of write, at random from the seed. */
final class OperationMix {

    static final EntryPredicate<String, Integer> SEVENTH = (key, value) -> value % 7 == 0;

    private OperationMix() {}

    /**
     * Starts the task on {@code node}. The keys are {@code k-0} to {@code k-119}.
     *
     * @param id       tells the mixes of one simulation apart: their values and their draws differ
     * @param lifetime about the longest life of an entry written with a deadline
     * @param destroys whether the map is destroyed from time to time
     * @param stopped  ends the task
     * @param running  goes down by one when the task has ended
     * @param done     counts the operations that were not refused
     */
    static void start(
            Simulation sim,
            SimNode node,
            int id,
            Duration lifetime,
            boolean destroys,
            AtomicBoolean stopped,
            AtomicInteger running,
            AtomicInteger done) {
        int longest = Math.toIntExact(lifetime.toMillis());
        node.run("mixer-" + id, () -> {
            Random r = new Random(sim.seed() * 17 + id);
            LegioMap<String, Integer> map = node.map("m");
            int next = 1;
            try {
                while (!stopped.get()) {
                    String key = "k-" + r.nextInt(120);
                    int value = id * 1_000_000 + next++;
                    try {
                        switch (r.nextInt(destroys ? 15 : 14)) {
                            case 0 -> map.remove(key);
                            case 1 -> map.put(key, value, Duration.ofMillis(500 + r.nextInt(longest)));
                            case 2 -> map.setTtl(key, Duration.ofMillis(500 + r.nextInt(longest)));
                            case 3 -> map.removeAll(SEVENTH);
                            case 4 -> map.evict(key);
                            case 5 -> map.putTransient(key, value);
                            case 6 -> map.putAsync(key, value);
                            case 7 -> {
                                Map<String, Integer> batch = new HashMap<>();
                                for (int i = 0; i < 5; i++) batch.put("k-" + r.nextInt(120), value + i);
                                next += 5;
                                map.putAllAsync(batch);
                            }
                            case 8 -> {
                                if (r.nextInt(10) == 0) map.clear();
                            }
                            case 9 -> {
                                if (r.nextInt(10) == 0) map.evictAll();
                            }
                            case 10 -> map.set(key, value, Duration.ZERO, Duration.ofMillis(800 + r.nextInt(longest)));
                            case 11 -> map.delete(key);
                            case 14 -> {
                                if (r.nextInt(8) == 0)
                                    node.memberApi().objects().destroy("map", "m");
                            }
                            default -> map.put(key, value);
                        }
                        done.incrementAndGet();
                    } catch (LegioException | IllegalStateException refused) {
                        // a copy moving, or the map being destroyed
                    }
                    if (r.nextInt(3) == 0) node.sleep(Duration.ofMillis(r.nextInt(8)));
                }
            } finally {
                running.decrementAndGet();
            }
        });
    }
}

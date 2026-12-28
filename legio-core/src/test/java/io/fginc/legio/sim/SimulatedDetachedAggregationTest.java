package io.fginc.legio.sim;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.fginc.legio.ClusterJobs.State;
import io.fginc.legio.JobDefinition;
import io.fginc.legio.LegioMap;
import io.fginc.legio.Mandatum;
import io.fginc.legio.PartitionMapper;
import java.time.Duration;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;

class SimulatedDetachedAggregationTest {
    private static final Duration LIMIT = Duration.ofMinutes(2);
    private static final Map<Long, AtomicInteger> VISITS = new ConcurrentHashMap<>();

    @Test
    void losingAPrimaryAfterItsMapperRanReplaysOnlyTheMissingContribution() {
        Seeds.check(
                builder -> builder.nodes(c -> c.taskConcurrency(1)).node("client", c -> c.liteMember(true)), sim -> {
                    var owner = sim.start();
                    var victim = sim.start();
                    var other = sim.start();
                    var client = sim.start("client");
                    sim.awaitMembers(4, owner, victim, other, client);
                    var map = owner.<String, Long>map("payments");
                    String id = keyOn(map, owner);
                    String key = keyOn(map, victim);
                    map.put(key, 42L);
                    map.put(id, 8L);

                    long seed = sim.seed();
                    var visits = new AtomicInteger();
                    VISITS.put(seed, visits);
                    try {
                        PartitionMapper<String, Long, long[]> subtotal = entries -> {
                            long sum = entries.mapToLong(e -> {
                                        if (key.equals(e.getKey()))
                                            VISITS.get(seed).incrementAndGet();
                                        return e.getValue();
                                    })
                                    .sum();
                            return new long[] {1, sum};
                        };
                        var task = Mandatum.aggregate(
                                "payments", subtotal, (x, y) -> new long[] {x[0] + y[0], x[1] + y[1]});
                        var definition =
                                JobDefinition.of(task).readableBy(owner.member().uuid());
                        client.jobs().submitDetached(id, definition);
                        client.crash();
                        // Stop the remote primary between executing the mapper and delivering its answer.
                        sim.await("mapped on the victim", () -> visits.get() == 1, LIMIT);
                        victim.crash();
                        sim.awaitMembers(2, owner, other);
                        sim.await(
                                "reduced after reassignment",
                                () -> owner.jobs().status(id).state() == State.SUCCEEDED,
                                LIMIT);
                        assertNotEquals(victim.member(), map.ownerOf(key).orElseThrow());
                        assertTrue(visits.get() >= 2, "the missing contribution was recomputed");
                        assertEquals(1, owner.jobs().status(id).attempts(), "coordinator stayed up");
                        int partitions = owner.node().partitions().partitionCount();
                        assertArrayEquals(new long[] {partitions, 50L}, (long[])
                                owner.jobs().result(id));
                    } finally {
                        VISITS.remove(seed);
                    }
                });
    }

    private static String keyOn(LegioMap<String, Long> map, SimNode owner) {
        for (int i = 0; ; i++) {
            String key = "p-" + i;
            if (owner.member().equals(map.ownerOf(key).orElseThrow())) return key;
        }
    }
}

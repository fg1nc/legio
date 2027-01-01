package io.fginc.legio.sim;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.fginc.legio.Redundancy;
import io.fginc.legio.internal.store.InMemoryPartitionStore;
import io.fginc.legio.spi.PartitionStore;
import io.fginc.legio.spi.StoredEntry;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Proxy;
import java.time.Duration;
import java.util.HashSet;
import java.util.Set;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Consumer;
import org.junit.jupiter.api.Test;

/**
 * An operation that needs the keys of a map, or their number, asks its store for no value: a store that
 * keeps them off the heap would copy the partition to answer.
 */
class ScansWithoutValuesSimulationTest {

    private static final int ENTRIES = 200;

    @Test
    void sizeLocalKeysEvictAllAndClearScanNoValue() {
        AtomicLong scanned = new AtomicLong();
        Seeds.check(
                b -> b.nodes(c -> c.partitionCount(8)
                        .backupCount(1)
                        .antiEntropyInterval(Duration.ZERO)
                        .persistentMaps("kept")
                        .partitionStore(n -> counting(new InMemoryPartitionStore(n), scanned))),
                sim -> {
                    SimNode a = sim.start(), b = sim.start();
                    sim.awaitMembers(2, a, b);
                    SimulatedClusterTest.awaitRedundancy(sim, a, Redundancy.SAFE);
                    var expiring = a.<Integer, String>map("expiring");
                    var kept = a.<Integer, String>map("kept");
                    var memory = a.<Integer, String>map("memory");
                    for (int k = 0; k < ENTRIES; k++) {
                        expiring.set(k, "value-" + k, Duration.ofHours(1));
                        kept.set(k, "value-" + k);
                        memory.set(k, "value-" + k);
                    }
                    for (int k = 0; k < 10; k++) expiring.set(ENTRIES + k, "short", Duration.ofMillis(500));
                    sim.runFor(Duration.ofMillis(501)); // judged expired by the scan, purged or not
                    scanned.set(0);

                    assertEquals(ENTRIES, expiring.size());
                    Set<Integer> local =
                            new HashSet<>(a.<Integer, String>map("expiring").localKeySet());
                    local.addAll(b.<Integer, String>map("expiring").localKeySet());
                    assertEquals(ENTRIES, local.size());
                    expiring.evictAll();
                    assertEquals(0, expiring.size());
                    memory.clear();
                    assertTrue(memory.isEmpty());
                    kept.clear();
                    assertTrue(kept.isEmpty());
                    assertEquals(0, scanned.get(), "value bytes given by the scans");
                });
    }

    /** {@code store}, adding to {@code scanned} the value bytes its scans give. */
    private static PartitionStore counting(PartitionStore store, AtomicLong scanned) {
        return (PartitionStore) Proxy.newProxyInstance(
                PartitionStore.class.getClassLoader(), new Class<?>[] {PartitionStore.class}, (proxy, method, args) -> {
                    if (method.getName().equals("forEach")) {
                        @SuppressWarnings("unchecked")
                        var action = (Consumer<StoredEntry>) args[args.length - 1];
                        args[args.length - 1] = (Consumer<StoredEntry>) e -> {
                            if (!e.value().removed())
                                scanned.addAndGet(e.value().value().length);
                            action.accept(e);
                        };
                    }
                    try {
                        return method.invoke(store, args);
                    } catch (InvocationTargetException e) {
                        throw e.getCause();
                    }
                });
    }
}

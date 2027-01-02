package io.fginc.legio.sim;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.fginc.legio.LegioConfig;
import io.fginc.legio.Redundancy;
import io.fginc.legio.ReplicaState;
import io.fginc.legio.api.DistributedObjects;
import java.time.Duration;
import org.junit.jupiter.api.Test;

class JournalHealthSimulationTest {
    @Test
    void aFailedJournalCannotCountTowardsSafeEvenAfterTheDiskRecovers() {
        Seeds.runOne(
                547,
                b -> b.nodes(c -> c.partitionCount(7)
                        .backupCount(2)
                        .persistentMaps("orders")
                        .persistenceSync(LegioConfig.PersistenceSync.INTERVAL)
                        .persistenceSyncInterval(Duration.ofMinutes(1))),
                sim -> {
                    SimNode first = sim.start();
                    SimNode second = sim.start();
                    SimNode third = sim.start();
                    sim.awaitMembers(3, first, second, third);
                    SimulatedClusterTest.awaitRedundancy(sim, first, Redundancy.SAFE);
                    first.map("orders").set("k", "v");
                    sim.runFor(Duration.ofMillis(100));
                    var journal = third.node().journal();
                    sim.disk(third.host()).failNextForce();
                    assertFalse(journal.syncDirty());
                    assertNotNull(journal.failure());
                    // Only one force failed. The journal refuses changes until restart, even on a healthy disk.
                    assertEquals(Redundancy.AT_RISK, third.info().redundancy());
                    for (SimNode observer : new SimNode[] {first, second, third}) {
                        var info = sim.result(observer.clusterInfo(), Duration.ofSeconds(10));
                        assertEquals(Redundancy.AT_RISK, info.redundancy());
                        assertEquals(7, info.partitionsAtRisk());
                        for (var partition : info.partitions()) {
                            assertNotEquals(
                                    ReplicaState.ACTIVE, partition.copies().get(third.member()));
                            assertEquals(ReplicaState.ACTIVE, partition.copies().get(first.member()));
                            assertEquals(ReplicaState.ACTIVE, partition.copies().get(second.member()));
                        }
                    }
                    assertTrue(first.node().journal().syncDirty());
                    assertTrue(second.node().journal().syncDirty());
                    third.crash();
                    sim.powerLoss(third.host());
                    SimNode back = sim.start(third.host());
                    sim.awaitMembers(3, first, second, back);
                    SimulatedClusterTest.awaitRedundancy(sim, first, Redundancy.SAFE);
                    assertEquals("v", back.map("orders").get("k"));
                });
    }

    @Test
    void clearingOrDestroyingAMapInMemoryNeverTouchesTheDisk() {
        Seeds.check(
                b -> b.nodes(c -> c.partitionCount(7)
                        .backupCount(1)
                        .persistentMaps("orders")
                        .persistenceSync(LegioConfig.PersistenceSync.ALWAYS)),
                sim -> {
                    SimNode first = sim.start();
                    SimNode second = sim.start();
                    sim.awaitMembers(2, first, second);
                    SimulatedClusterTest.awaitRedundancy(sim, first, Redundancy.SAFE);
                    first.map("orders").set("k", "v");
                    var memory = first.<String, String>map("memory");
                    for (int i = 0; i < 20; i++) memory.set("k" + i, "v");
                    long records = records(first, second);
                    memory.clear();
                    assertTrue(memory.isEmpty());
                    memory.set("k", "v");
                    first.memberApi().objects().destroy(DistributedObjects.MAP, "memory");
                    assertTrue(memory.isEmpty());
                    assertEquals(records, records(first, second));
                    first.memberApi().objects().destroy(DistributedObjects.MAP, "orders");
                    assertTrue(records(first, second) > records, "the destruction of a persistent map is kept");
                });
    }

    private static long records(SimNode... nodes) {
        long records = 0;
        for (SimNode node : nodes) records += node.node().journal().stats().records();
        return records;
    }

    @Test
    void aMapInMemoryIsClearedEvenAfterTheJournalFailed() {
        Seeds.check(
                b -> b.nodes(c -> c.partitionCount(7)
                        .backupCount(1)
                        .persistentMaps("orders")
                        .persistenceSync(LegioConfig.PersistenceSync.INTERVAL)
                        .persistenceSyncInterval(Duration.ofMinutes(1))),
                sim -> {
                    SimNode first = sim.start();
                    SimNode second = sim.start();
                    sim.awaitMembers(2, first, second);
                    SimulatedClusterTest.awaitRedundancy(sim, first, Redundancy.SAFE);
                    first.map("orders").set("k", "v");
                    sim.runFor(Duration.ofMillis(100));
                    sim.disk(second.host()).failNextForce();
                    assertFalse(second.node().journal().syncDirty());
                    var memory = first.<String, String>map("memory");
                    for (int i = 0; i < 20; i++) memory.set("k" + i, "v");
                    memory.clear();
                    assertTrue(memory.isEmpty());
                });
    }
}

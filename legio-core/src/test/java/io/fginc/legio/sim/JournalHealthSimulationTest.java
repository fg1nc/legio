package io.fginc.legio.sim;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.fginc.legio.LegioConfig;
import io.fginc.legio.Redundancy;
import io.fginc.legio.ReplicaState;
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
}

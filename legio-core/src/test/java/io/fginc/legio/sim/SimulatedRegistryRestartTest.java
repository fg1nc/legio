package io.fginc.legio.sim;

import static org.junit.jupiter.api.Assertions.*;

import java.nio.file.Path;
import java.time.Duration;
import java.util.List;
import org.junit.jupiter.api.Test;

class SimulatedRegistryRestartTest {
    private static final Duration WITHIN = Duration.ofSeconds(60);

    @Test
    void allFixedVotersRecoverTheRegistryAndRejectAnObsoleteMandateAfterPowerLoss() {
        Seeds.check(
                builder -> builder.mapsOnly()
                        .nodes(c -> c.partitionCount(7)
                                .cpVoters("A", "B", "D")
                                .cpSnapshotEntries(2)
                                .persistentMaps("kept")
                                .persistenceDir(Path.of(Simulation.MAPS_DIR).toAbsolutePath()))
                        .node("node-1", c -> c.nodeId("A"))
                        .node("node-2", c -> c.nodeId("B"))
                        .node("node-3", c -> c.nodeId("D")),
                sim -> {
                    var voters = List.of(sim.start(), sim.start(), sim.start());
                    ready(sim, voters);
                    var before = voters.getFirst().raftGroups().registry("stream@1");
                    byte[] old = {1};
                    byte[] current = {2};
                    assertTrue(before.compareAndSet("job", null, old, true));
                    assertTrue(before.compareAndSet("job", old, current, true));
                    sim.await(
                            "registry snapshots on all voters",
                            () -> voters.stream()
                                    .allMatch(n -> n.cp().groups().stream()
                                            .anyMatch(g -> g.name().equals("legio.engines") && g.snapshotIndex() > 0)),
                            WITHIN);
                    voters.forEach(SimNode::crash);
                    voters.forEach(n -> sim.powerLoss(n.host()));
                    var restarted =
                            voters.stream().map(n -> sim.start(n.host())).toList();
                    ready(sim, restarted);
                    var after = restarted.getLast().raftGroups().registry("stream@1");
                    assertArrayEquals(current, after.read("job"));
                    assertEquals(List.of("job"), after.keys(true));
                    assertFalse(after.compareAndSet("job", old, new byte[] {3}, false));
                    assertTrue(after.compareAndSet("job", current, new byte[] {4}, false));
                    assertEquals(
                            List.of(),
                            restarted
                                    .getFirst()
                                    .raftGroups()
                                    .registry("stream@1")
                                    .keys(true));
                });
    }

    private static void ready(Simulation sim, List<SimNode> voters) {
        sim.awaitMembers(3, voters.toArray(SimNode[]::new));
        sim.await(
                "fixed registry leader",
                () -> voters.stream()
                        .anyMatch(n -> n.cp().groups().stream()
                                .anyMatch(g -> g.name().equals("legio.engines") && g.leading())),
                WITHIN);
    }
}

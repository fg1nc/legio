package io.fginc.legio.stress;

import static org.junit.jupiter.api.Assertions.*;

import java.time.Duration;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import org.junit.jupiter.api.Test;

class DiskRecoveryTest {
    private static final Node FIRST = new Node(1, 1, "one");
    private static final Node SECOND = new Node(1, 2, "two");
    private static final Node OTHER = new Node(2, 1, "three");
    private static final List<Node> NODES = List.of(FIRST, SECOND, OTHER);

    private static Api.Reply metrics(int atRisk) {
        return new Api.Reply(200, """
                legio_ready 1
                legio_members_alive 3
                legio_members_suspect 0
                legio_placement_topology_aware 1
                legio_placement_degraded_partitions 0
                legio_persistence_phase 3
                legio_persistence_lost_partitions 0
                legio_partitions_at_risk %d
                legio_file_blocks_at_risk 0
                """.formatted(atRisk), null);
    }

    @Test
    void repairsOnlyTheAffectedMachineWhileBothJournalsKeepTheClusterAtRisk() throws Exception {
        Set<Node> failed = new HashSet<>(List.of(FIRST, SECOND));
        List<Node> restarted = new ArrayList<>();
        DiskRecovery.repair(NODES, 1, Duration.ZERO, node -> metrics(failed.contains(node) ? 7 : 0), node -> {
            assertTrue(failed.remove(node));
            restarted.add(node);
        });
        assertEquals(List.of(FIRST, SECOND), restarted);
    }

    @Test
    void cannotProceedUntilThePreviousServerHasRecovered() {
        List<Node> restarted = new ArrayList<>();
        assertThrows(
                IllegalStateException.class,
                () -> DiskRecovery.repair(
                        NODES, 1, Duration.ZERO, node -> metrics(node == OTHER ? 0 : 7), restarted::add));
        assertEquals(List.of(FIRST), restarted);
    }

    @Test
    void missingReportsOrDegradationOutsideTheFaultBlockRepair() {
        for (var problem : List.of(
                new Api.Reply(0, "", null),
                new Api.Reply(200, "", null),
                metrics(1),
                new Api.Reply(200, metrics(0).body().replace("members_alive 3", "members_alive 2"), null),
                new Api.Reply(
                        200, metrics(0).body().replace("degraded_partitions 0", "degraded_partitions 1"), null))) {
            assertThrows(
                    IllegalStateException.class,
                    () -> DiskRecovery.repair(
                            NODES,
                            1,
                            Duration.ZERO,
                            node -> node == OTHER ? problem : metrics(7),
                            node -> fail(node.name())));
        }
    }
}

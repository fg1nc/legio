package io.fginc.legio.stream;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.fginc.legio.Member;
import io.fginc.legio.spi.ServiceDirectory.Capability;
import io.fginc.legio.stream.api.SubtaskId;
import java.util.List;
import java.util.Map;
import java.util.Set;
import org.junit.jupiter.api.Test;

class StreamRegistryTest {
    @Test
    void aDeploymentCannotOmitContractsFromTheRecordedPlan() {
        var storage = new StreamStorage();
        var registry = new StreamRegistry(storage, "C", storage, storage);
        var required = Set.of(new Capability("stream.kafka", 1));
        var job = StreamJobState.start("orders", "C", "1", 10, 0, required, new int[] {1}, 300, 5000)
                .deployed(1, 0, List.of(List.of("C")), Map.of(), Map.of("C", 1L), 1);
        assertTrue(registry.create("orders", new byte[] {1}, job.encode(), KeptSplits.none()));
        assertTrue(registry.accepts(deploy(required)));
        assertFalse(registry.accepts(deploy(Set.of())));
    }

    private StreamMessages.Deploy deploy(Set<Capability> requirements) {
        var member = new Member("C", "host-c", 5701, false);
        return new StreamMessages.Deploy(
                "orders",
                1,
                member,
                1,
                requirements,
                true,
                -1,
                0,
                new int[] {1},
                List.of(member),
                List.of(new StreamMessages.Assigned(0, 0, List.of())));
    }

    @Test
    void aCancelledJobRetainsItsFinalDecisionForTheSweep() {
        var storage = new StreamStorage();
        var registry = new StreamRegistry(storage, "C", storage, storage);
        String id = "orders";
        var task = new SubtaskId(id, 0, 0, 1);
        var job = StreamJobState.start(id, "C", "1", 10, 0, Set.of(), new int[] {1}, 300, 5000)
                .deployed(1, 0, List.of(List.of("C")), Map.of(), Map.of("C", 1L), 1);
        assertTrue(registry.create(id, new byte[] {1}, job.encode(), KeptSplits.none()));
        var record = CheckpointRecord.begin("C", List.of(task), 1)
                .triggered(2)
                .completed(3)
                .triggered(4);
        assertTrue(registry.replaceCheckpoint(id, null, record.encode(id)));
        assertTrue(registry.replaceState(
                id,
                job.encode(),
                job.withStatus(StreamJobState.Status.CANCELLED, null, 5).encode()));
        assertEquals(1, registry.lastComplete(id));
        assertTrue(registry.committed(task, 1, 1));
        assertFalse(registry.committed(task, 2, 1));
        assertFalse(registry.committed(task, 1, 2));
    }

    @Test
    void takeoverBetweenTheLastAcknowledgementAndThePublicationFencesTheOldAttempt() {
        var storage = new StreamStorage();
        var c = new StreamRegistry(storage, "C", storage, storage);
        var d = new StreamRegistry(storage, "D", storage, storage);
        String id = "prices";
        SubtaskId first = new SubtaskId(id, 0, 0, 1);
        var deployment = StreamJobState.start(id, "C", "1", 10, 0, Set.of(), new int[] {1}, 300, 5000)
                .deployed(1, 0, List.of(List.of("C")), Map.of(), Map.of("C", 1L), 1);
        assertTrue(c.create(id, new byte[] {1}, deployment.encode(), KeptSplits.none()));
        var pending = CheckpointRecord.begin("C", List.of(first), 1)
                .triggered(2)
                .completed(3)
                .triggered(4);
        assertTrue(c.replaceCheckpoint(id, null, pending.encode(id)));
        var claimed = deployment.withOwner("D", "2", 20, 5);
        // C read the old mandate. D claims the job before the CAS that would authorize output.
        storage.beforeDecision = () -> assertTrue(d.replaceState(id, deployment.encode(), claimed.encode()));
        assertFalse(
                c.replaceCheckpoint(id, pending.encode(id), pending.completed(6).encode(id)));
        assertFalse(c.committed(first, 2, 1));
        var retained = CheckpointRecord.decode(d.checkpoint(id));
        assertEquals(1, retained.lastComplete());
        assertEquals(Checkpoints.NONE, retained.pending());

        var next = claimed.deployed(2, 0, List.of(List.of("D")), Map.of(), Map.of("D", 1L), 7);
        assertTrue(d.replaceState(id, claimed.encode(), next.encode()));
        var resumed = retained.begunAgain("D", List.of(first.inGeneration(2)), 8)
                .triggered(9)
                .completed(10);
        assertTrue(d.replaceCheckpoint(id, retained.encode(id), resumed.encode(id)));
        assertTrue(d.committed(first.inGeneration(2), 3, 1));
        assertFalse(d.committed(first.inGeneration(2), 3, 2));
        assertFalse(c.committed(first, 2, 1));
        assertFalse(c.replaceState(
                id, deployment.encode(), deployment.withLease(30, 11).encode()));
    }
}

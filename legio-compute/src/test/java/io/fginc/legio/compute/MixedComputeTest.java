package io.fginc.legio.compute;

import static org.junit.jupiter.api.Assertions.*;

import io.fginc.legio.compute.ComputeMessages.PaidTask;
import io.fginc.legio.compute.ComputeMessages.TaskRequest;
import io.fginc.legio.compute.protocol.WorkerCapacity;
import io.fginc.legio.engine.Codec;
import io.fginc.legio.engine.Compute;
import io.fginc.legio.spi.ServiceDirectory;
import java.util.HexFormat;
import java.util.List;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import org.junit.jupiter.api.Test;

class MixedComputeTest {
    // Produced by the published 1.6.2 server's TaskRequest.write.
    private static final String TASK = "000000000000000700000000000000090100046e6f646500096c6f63616c686f7374"
            + "00001645000000ffffffff00000000000000012a";
    private static final String CONTEXT = "00066f7264657273000744415441534554000000030000000000000005";

    @Test
    void operation70RemainsReadableInBothDirections() {
        assertEquals(70, TaskRequest.TYPE.id());
        for (String hex : new String[] {TASK, TASK + CONTEXT}) {
            byte[] legacy = HexFormat.of().parseHex(hex);
            var task = Codec.decodeExact(legacy, TaskRequest.TYPE.reader()::read);
            assertEquals("node", task.caller().uuid());
            assertArrayEquals(new byte[] {42}, task.payload());
            assertEquals(hex.equals(TASK) ? null : new Compute.Context("orders", "DATASET", 3, 5), task.context());
            assertArrayEquals(legacy, Codec.encode(task::write));
        }
    }

    @Test
    void delegatedQuotaUsesItsOwnOperationWithoutChangingTheTask() {
        byte[] legacy = HexFormat.of().parseHex(TASK + CONTEXT);
        var task = Codec.decodeExact(legacy, TaskRequest.TYPE.reader()::read);
        var paid = new PaidTask("submitter", task);
        assertNotEquals(TaskRequest.TYPE.id(), PaidTask.TYPE.id());
        var received = Codec.decodeExact(Codec.encode(paid::write), PaidTask.TYPE.reader()::read);
        assertEquals("submitter", received.payer());
        assertArrayEquals(legacy, Codec.encode(received.task()::write));
    }

    @Test
    void probingEachWorkerDoesNotListTheClusterAgain() {
        var directory = new ServiceDirectory() {
            public List<Target> targets(Capability capability) {
                return fail("listing workers for a known target");
            }

            public List<Target> targets(Capability capability, Set<Capability> requirements) {
                return fail("listing workers for a known target");
            }

            public boolean eligible(Target target, Set<Capability> requirements) {
                assertEquals(Set.of(PayerCapability.PAYER), requirements);
                return target.generation() == 2;
            }

            public CompletableFuture<byte[]> request(Target target, String operation, byte[] payload) {
                assertEquals(target.generation() == 2 ? "available-slot-v2" : "available-slot-v1", operation);
                return CompletableFuture.completedFuture(new byte[] {1});
            }
        };
        for (long generation : new long[] {1, 2}) {
            for (int i = 0; i < 128; i++) {
                var worker = new ServiceDirectory.Target("worker-" + i, generation, Compute.WORKER);
                assertTrue(WorkerCapacity.available(directory, worker, "payer").join());
            }
        }
    }

    @Test
    void capacityProbesUseTheContractOfTheAdvertisedGeneration() {
        var old = new ServiceDirectory.Target("node", 1, Compute.WORKER);
        var upgraded = new ServiceDirectory.Target("node", 2, Compute.WORKER);
        var directory = new ServiceDirectory() {
            public List<Target> targets(Capability capability) {
                return List.of(upgraded);
            }

            public List<Target> targets(Capability capability, Set<Capability> requirements) {
                assertEquals(Compute.WORKER, capability);
                assertEquals(Set.of(PayerCapability.PAYER), requirements);
                return List.of(upgraded);
            }

            public CompletableFuture<byte[]> request(Target target, String operation, byte[] payload) {
                if (target.equals(old)) {
                    assertEquals("available-slot-v1", operation);
                    assertEquals(0, payload.length);
                } else {
                    assertEquals("available-slot-v2", operation);
                    assertEquals("payer", Codec.decodeExact(payload, in -> in.readUTF()));
                }
                return CompletableFuture.completedFuture(new byte[] {1});
            }
        };
        assertTrue(WorkerCapacity.available(directory, old, "payer").join());
        assertTrue(WorkerCapacity.available(directory, upgraded, "payer").join());
    }
}

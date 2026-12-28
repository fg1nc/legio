package io.fginc.legio.raft;

import static org.junit.jupiter.api.Assertions.*;

import io.fginc.legio.api.LegioException;
import io.fginc.legio.internal.time.ThreadScheduler;
import java.time.Duration;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.atomic.AtomicLong;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

class EngineRegistryTest {
    private final ThreadScheduler scheduler = new ThreadScheduler();
    private final AtomicLong ids = new AtomicLong();
    private final RegistryMachine machine = new RegistryMachine();
    private final InstantRaftGroup group = group(machine);

    private static InstantRaftGroup group(RegistryMachine machine) {
        return new InstantRaftGroup(EngineRegistry.GROUP, machine);
    }

    private EngineRegistry registry(InstantRaftGroup raft, String name) {
        return new EngineRegistry(
                new EngineRegistry.Client(raft, scheduler, Duration.ofSeconds(2), () -> "op-" + ids.incrementAndGet()),
                name);
    }

    @AfterEach
    void close() {
        scheduler.close();
    }

    @Test
    void updatesAndActiveIndexAreAtomicAndIsolatedAcrossEngines() {
        var dataset = registry(group, "dataset@1");
        var stream = registry(group, "stream@1");
        byte[] initial = {1};
        byte[] replacement = {2};
        assertTrue(dataset.compareAndSet("job", null, initial, true));
        assertNull(stream.read("job"));
        assertTrue(stream.compareAndSet("job", null, replacement, false));
        assertFalse(dataset.compareAndSet("job", null, replacement, false));
        assertEquals(List.of("job"), dataset.keys(true));
        assertEquals(List.of(), stream.keys(true));
        assertArrayEquals(initial, dataset.read("job"));
        byte[] read = dataset.read("job");
        read[0] = 9;
        assertTrue(dataset.compareAndSet("job", initial, replacement, false));
        assertEquals(List.of("job"), dataset.keys(false));
        assertEquals(List.of(), dataset.keys(true));
        assertTrue(stream.compareAndSet("other", null, initial, true));
        assertFalse(stream.compareAndSet("other", replacement, null, false));
        assertTrue(stream.compareAndSet("other", initial, null, false));
        assertNull(stream.read("other"));
        assertEquals(List.of("job"), stream.keys(false));
        assertEquals(List.of(), stream.keys(true));
        assertEquals(List.of("job"), dataset.keys(false));
        var restored = new RegistryMachine();
        restored.restore(machine.snapshot());
        assertArrayEquals(machine.snapshot(), restored.snapshot());
    }

    @Test
    void aLostAcknowledgementAndASnapshotPreserveTheOriginalDecision() {
        var registry = registry(group, "dataset@1");
        group.loseAnswers(1);
        assertTrue(registry.compareAndSet("x", null, new byte[] {1}, true));
        assertEquals(2, group.submits());
        var frozen = machine.captureSnapshot();
        assertTrue(registry.compareAndSet("x", new byte[] {1}, new byte[] {2}, false));
        var restored = new RegistryMachine();
        byte[] snapshot = frozen.get();
        restored.restore(snapshot);
        assertArrayEquals(snapshot, restored.snapshot());
        var after = registry(group(restored), "dataset@1");
        assertArrayEquals(new byte[] {1}, after.read("x"));
        assertEquals(List.of("x"), after.keys(true));
        ids.set(0);
        assertTrue(after.compareAndSet("x", null, new byte[] {1}, true), "replay must return the original success");
        assertFalse(after.compareAndSet("x", null, new byte[] {1}, true), "a new operation observes the conflict");
        assertThrows(
                RuntimeException.class,
                () -> new RegistryMachine().restore(Arrays.copyOf(snapshot, snapshot.length - 1)));
    }

    @Test
    void aRetryAfterEarlyEvictionAndRestartCannotApplyTheUpdateTwice() {
        var registry = registry(group, "stream@1");
        byte[] value = {1};
        assertTrue(registry.compareAndSet("x", null, value, false));
        // The condition will match again after another writer deactivates the entry.
        assertTrue(registry.compareAndSet("x", value, value, true));
        assertTrue(registry.compareAndSet("x", value, value, false));
        for (int i = 0; i < 10_000; i++) assertFalse(registry.compareAndSet("x", null, value, true));

        var restored = new RegistryMachine();
        restored.restore(machine.snapshot());
        var raft = group(restored);
        var after = registry(raft, "stream@1");
        ids.set(1);
        raft.refuseSubmits(1); // Only the retry reaches the restored machine.
        var refusal = assertThrows(LegioException.class, () -> after.compareAndSet("x", value, value, true));
        assertTrue(refusal.getMessage().contains("Unknown outcome"));
        assertEquals(List.of(), after.keys(true));
        assertArrayEquals(value, after.read("x"));
    }

    @Test
    void losingTheMajorityCannotAcknowledgeAWrite() {
        group.refuseSubmits(3);
        var registry = registry(group, "stream@1");
        assertThrows(LegioException.class, () -> registry.compareAndSet("x", null, new byte[] {1}, true));
        assertNull(registry.read("x"));
        assertEquals(List.of(), registry.keys(true));
        assertTrue(registry.compareAndSet("x", null, new byte[] {1}, true));
    }
}

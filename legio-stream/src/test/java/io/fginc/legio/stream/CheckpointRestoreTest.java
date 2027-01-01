package io.fginc.legio.stream;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;

import io.fginc.legio.api.LegioException;
import io.fginc.legio.spi.Clock;
import io.fginc.legio.spi.Serializer;
import io.fginc.legio.stream.api.SubtaskId;
import java.io.IOException;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;

class CheckpointRestoreTest {
    private static final SubtaskId TASK = new SubtaskId("orders", 0, 0, 1);
    private static final CheckpointRecord FIRST =
            CheckpointRecord.begin("a", List.of(TASK), 0).triggered(1).completed(2);
    private static final CheckpointRecord SECOND =
            FIRST.begunAgain("b", List.of(TASK.inGeneration(2)), 3).triggered(4).completed(5);
    private long elapsed;
    private final StreamStorage maps = new StreamStorage();
    private final Serializer format = maps;
    private final CheckpointService service = new CheckpointService(
            Duration.ofSeconds(1),
            Duration.ofSeconds(5),
            Duration.ofSeconds(5),
            new Clock() {
                public long millis() {
                    return 0;
                }

                public long nanos() {
                    return elapsed;
                }
            },
            null,
            null,
            maps,
            null,
            format,
            null);

    @Test
    void retriesWhenCleanupOvertakesTheFirstRead() throws IOException {
        restoreDuringCleanup(0);
    }

    @Test
    void discardsTheOldPrefixWhenCleanupOvertakesALaterRead() throws IOException {
        restoreDuringCleanup(1);
    }

    private void restoreDuringCleanup(int missing) throws IOException {
        publish(FIRST);
        piece(FIRST, 0, 42);
        piece(FIRST, 1, 43);
        piece(SECOND, 0, 11);
        piece(SECOND, 1, 12);
        // Interleave completion and reclamation just before the requested piece is read.
        var reads = new AtomicInteger();
        maps.beforeRead = map -> {
            if (CheckpointService.STATES.equals(map) && reads.getAndIncrement() == missing) {
                publish(SECOND);
                maps.delete(CheckpointService.STATES, key(FIRST, missing));
            }
        };
        Checkpoints.Restored restored = service.restore(TASK.inGeneration(3));
        assertNotNull(restored);
        assertEquals(2, restored.checkpoint());
        assertArrayEquals(new byte[] {11, 12}, restored.state().readAllBytes());
    }

    @Test
    void aMissingPieceOfTheCurrentSnapshotIsNotAnEmptyStart() {
        assertNull(service.restore(TASK));
        publish(FIRST);
        assertThrows(LegioException.class, () -> service.restore(TASK));
        piece(FIRST, 0, 42);
        assertThrows(LegioException.class, () -> service.restore(TASK));
    }

    /** A subtask reads its snapshot as it goes: the gap shows when it comes to it, never as an end. */
    @Test
    void aSubtaskNeverStartsFromAnIncompleteSnapshot() throws IOException {
        publish(FIRST);
        var from = new Checkpoints.Start(FIRST.lastComplete(), FIRST.completeGeneration());
        assertThrows(LegioException.class, () -> service.restore(TASK.inGeneration(2), from));
        piece(FIRST, 0, 42);
        var incomplete = assertThrows(
                LegioException.class,
                () -> service.restore(TASK.inGeneration(2), from).state().readAllBytes());
        assertEquals("Missing snapshot data for " + TASK.inGeneration(2) + " in checkpoint 1", incomplete.getMessage());
        piece(FIRST, 1, 43);
        assertArrayEquals(
                new byte[] {42, 43},
                service.restore(TASK.inGeneration(2), from).state().readAllBytes());
    }

    @Test
    void exportRestartsAllOperatorsWhenCleanupReclaimsTheSecondOne() {
        var other = new SubtaskId(TASK.job(), 1, 0, 1);
        var first = CheckpointRecord.begin("a", List.of(TASK, other), 0)
                .triggered(1)
                .completed(2);
        var second = first.begunAgain("b", List.of(TASK.inGeneration(2), other.inGeneration(2)), 3)
                .triggered(4)
                .completed(5);
        publish(first);
        piece(first, 0, 42);
        piece(first, 1, 43);
        piece(second, 0, 11);
        piece(second, 1, 12);
        var key =
                new CheckpointService.StateKey(TASK.job(), second.lastComplete(), 1, 0, 0, second.completeGeneration());
        byte[] data = {SnapshotWriter.LAST, 13};
        maps.set(CheckpointService.STATES, format.toBytes(key.toString()), format.toBytes(data), false);
        var reads = new AtomicInteger();
        maps.beforeRead = map -> {
            if (CheckpointService.STATES.equals(map) && reads.getAndIncrement() == 2) publish(second);
        };
        var saved = service.export(TASK.job(), new byte[] {9}, new int[] {1, 1});
        assertEquals(second.lastComplete(), saved.checkpoint());
        assertArrayEquals(new byte[] {11, 12}, saved.operators().getFirst().getFirst());
        assertArrayEquals(new byte[] {13}, saved.operators().getLast().getFirst());
    }

    @Test
    void exportDoesNotRetryAnIncompleteCurrentSnapshotOrExceedItsRetryBudget() {
        publish(FIRST);
        var incomplete =
                assertThrows(LegioException.class, () -> service.export(TASK.job(), new byte[0], new int[] {1}));
        assertEquals("Missing snapshot data for orders in checkpoint 1", incomplete.getMessage());
        maps.beforeRead = map -> {
            if (CheckpointService.STATES.equals(map)) {
                publish(SECOND);
                elapsed = Duration.ofSeconds(5).toNanos();
            }
        };
        var timeout = assertThrows(LegioException.class, () -> service.export(TASK.job(), new byte[0], new int[] {1}));
        assertEquals("Checkpoints advanced during export of orders for PT5S", timeout.getMessage());
    }

    private void publish(CheckpointRecord record) {
        maps.set(CheckpointService.JOBS, format.toBytes(TASK.job()), format.toBytes(record.encode(TASK.job())), false);
    }

    private byte[] key(CheckpointRecord record, int chunk) {
        return format.toBytes(new CheckpointService.StateKey(
                        TASK.job(),
                        record.lastComplete(),
                        TASK.operator(),
                        TASK.index(),
                        chunk,
                        record.completeGeneration())
                .toString());
    }

    private void piece(CheckpointRecord record, int chunk, int value) {
        byte[] piece = {chunk == 0 ? SnapshotWriter.MORE : SnapshotWriter.LAST, (byte) value};
        maps.set(CheckpointService.STATES, key(record, chunk), format.toBytes(piece), false);
    }
}

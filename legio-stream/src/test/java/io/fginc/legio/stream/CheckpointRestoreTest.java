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
import java.nio.ByteBuffer;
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
                    return 0;
                }
            },
            null,
            null,
            maps,
            null,
            format,
            null);

    @Test
    void retriesWhenCleanupOvertakesTheFirstRead() {
        restoreDuringCleanup(0);
    }

    @Test
    void discardsTheOldPrefixWhenCleanupOvertakesALaterRead() {
        restoreDuringCleanup(1);
    }

    private void restoreDuringCleanup(int missing) {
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
        assertArrayEquals(new byte[] {11, 12}, restored.state());
    }

    @Test
    void aMissingPieceOfTheCurrentSnapshotIsNotAnEmptyStart() {
        assertNull(service.restore(TASK));
        publish(FIRST);
        assertThrows(LegioException.class, () -> service.restore(TASK));
        piece(FIRST, 0, 42);
        assertThrows(LegioException.class, () -> service.restore(TASK));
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
        byte[] piece =
                chunk == 0 ? ByteBuffer.allocate(5).putInt(2).put((byte) value).array() : new byte[] {(byte) value};
        maps.set(CheckpointService.STATES, key(record, chunk), format.toBytes(piece), false);
    }
}

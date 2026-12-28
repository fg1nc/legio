package io.fginc.legio.stream;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.fginc.legio.stream.api.SubtaskId;
import java.util.List;
import org.junit.jupiter.api.Test;

class CheckpointRecordTest {

    private static final List<SubtaskId> SUBTASKS =
            List.of(new SubtaskId("job:1", 0, 0, 1), new SubtaskId("job:1", 0, 1, 1), new SubtaskId("job:1", 1, 0, 1));

    @Test
    void encodesAndDecodes() {
        CheckpointRecord record = CheckpointRecord.begin("m1", SUBTASKS, 100).triggered(200);
        CheckpointRecord read = CheckpointRecord.decode(record.encode("job:1"));
        assertEquals(record, read);
        assertEquals(SUBTASKS, read.subtasks());
    }

    @Test
    void numbersGoOnThroughAbortsAndNewBeginnings() {
        CheckpointRecord r = CheckpointRecord.begin("m1", SUBTASKS, 0);
        assertEquals(Checkpoints.NONE, r.pending());
        assertEquals(Checkpoints.NONE, r.lastComplete());

        r = r.triggered(10);
        assertEquals(1, r.pending());
        r = r.completed(20);
        assertEquals(1, r.lastComplete());
        assertEquals(Checkpoints.NONE, r.pending());
        assertEquals(10, r.triggeredAt());

        r = r.triggered(30);
        assertEquals(2, r.pending());
        r = r.aborted(40);
        assertEquals(Checkpoints.NONE, r.pending());
        assertEquals(1, r.lastComplete());

        r = r.triggered(50);
        assertEquals(3, r.pending());
        long version = r.version();
        r = r.begunAgain("m2", SUBTASKS.subList(0, 2), 60);
        assertEquals("m2", r.owner());
        assertEquals(Checkpoints.NONE, r.pending());
        assertEquals(1, r.lastComplete());
        assertEquals(3, r.lastTriggered());
        assertEquals(60, r.triggeredAt());
        assertTrue(r.version() > version);

        assertEquals(4, r.triggered(70).pending());
    }

    @Test
    void everyChangeRaisesTheVersion() {
        CheckpointRecord r = CheckpointRecord.begin("m1", SUBTASKS, 0);
        long v = r.version();
        for (CheckpointRecord next : List.of(r.triggered(1), r.aborted(1), r.begunAgain("m2", SUBTASKS, 1))) {
            assertTrue(next.version() > v);
        }
        assertThrows(IllegalStateException.class, () -> r.completed(1));
    }

    @Test
    void onlyTheLastCompleteAndThePendingCheckpointsAreKept() {
        CheckpointRecord r = CheckpointRecord.begin("m1", SUBTASKS, 0)
                .triggered(1)
                .completed(2) // 1 complete
                .triggered(3)
                .aborted(4) // 2 aborted
                .triggered(5)
                .completed(6) // 3 complete
                .triggered(7); // 4 pending
        assertTrue(r.obsolete(1, 1));
        assertTrue(r.obsolete(2, 1));
        assertFalse(r.obsolete(3, 1));
        assertFalse(r.obsolete(4, 1));
        assertFalse(r.obsolete(5, 1), "not triggered yet: a late writer of a future number is left alone");
    }

    @Test
    void onlyTheAwaitedGenerationCountsAndTheCompletingOneIsRestored() {
        CheckpointRecord r =
                CheckpointRecord.begin("m1", SUBTASKS, 0).triggered(1).completed(2);
        assertEquals(1, r.completeGeneration());
        List<SubtaskId> next = SUBTASKS.stream().map(s -> s.inGeneration(2)).toList();
        r = r.triggered(3).begunAgain("m2", next, 4).triggered(5);
        assertEquals(2, r.generation());
        assertEquals(1, r.completeGeneration(), "checkpoint 1 was written by generation 1");
        assertFalse(r.obsolete(1, 1));
        assertTrue(r.obsolete(1, 2), "nothing of generation 2 belongs to checkpoint 1");
        assertFalse(r.obsolete(3, 2));
        assertTrue(r.obsolete(3, 1), "generation 1 no longer counts for the checkpoint in progress");
        r = r.completed(6);
        assertEquals(2, r.completeGeneration());
        assertEquals(r, CheckpointRecord.decode(r.encode("job:1")));

        List<SubtaskId> mixed = List.of(SUBTASKS.get(0), next.get(1));
        assertThrows(IllegalArgumentException.class, () -> CheckpointRecord.begin("m1", mixed, 0));
    }

    @Test
    void refusesASubtaskOfAnotherJob() {
        CheckpointRecord r = CheckpointRecord.begin("m1", List.of(new SubtaskId("other", 0, 0)), 0);
        assertThrows(IllegalArgumentException.class, () -> r.encode("job:1"));
    }
}

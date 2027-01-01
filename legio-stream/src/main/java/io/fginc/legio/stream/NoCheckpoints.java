package io.fginc.legio.stream;

import io.fginc.legio.stream.api.SubtaskId;
import java.util.function.BooleanSupplier;
import java.util.function.LongConsumer;

/**
 * No checkpoints: no barrier is ever injected, nothing is restored, so a restarted stream reads its
 * sources from where they are set to start, and sinks make what they write visible from time to
 * time (each element at least once). The mode of a job submitted where
 * {@code streamCheckpointInterval} is zero, the default.
 */
public final class NoCheckpoints implements Checkpoints {

    /** The one instance: it holds nothing. */
    public static final NoCheckpoints INSTANCE = new NoCheckpoints();

    private NoCheckpoints() {}

    @Override
    public long barrier(SubtaskId source) {
        return NONE;
    }

    @Override
    public SnapshotWriter snapshot(SubtaskId subtask, long checkpoint, BooleanSupplier open) {
        return SnapshotWriter.dropped();
    }

    @Override
    public Restored restore(SubtaskId subtask) {
        return null;
    }

    @Override
    public Restored restore(SubtaskId subtask, Start from) {
        return null;
    }

    @Override
    public AutoCloseable onComplete(String job, LongConsumer listener) {
        return () -> {};
    }
}

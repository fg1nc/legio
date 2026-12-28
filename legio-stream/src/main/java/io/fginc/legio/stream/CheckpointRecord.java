package io.fginc.legio.stream;

import io.fginc.legio.spi.BoundedInput;
import io.fginc.legio.stream.api.SubtaskId;
import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.ArrayList;
import java.util.List;

/**
 * Where the checkpoints of one stream job stand, as kept in the cluster: who triggers them, which
 * subtasks must acknowledge them, the last number used, the checkpoint in progress and the last
 * complete one. Every change is a compare-and-set on the previous bytes, and raises
 * {@link #version}: the versions order the changes, whoever made them.
 *
 * <p>A few dozen bytes plus 8 per subtask.
 *
 * @param owner         uuid of the member that triggers the checkpoints: the job's coordinator
 * @param version       raised by every change
 * @param subtasks      the subtasks that must acknowledge a checkpoint for it to be complete
 * @param lastTriggered the highest checkpoint number used, 0 before the first
 * @param pending       the checkpoint in progress, {@link Checkpoints#NONE} when none
 * @param triggeredAt   millis when the last checkpoint was triggered, or the job began
 * @param lastComplete  the last complete checkpoint, {@link Checkpoints#NONE} when none
 * @param updated       millis of the last change
 * @param generation    the generation of {@code subtasks}: only its acknowledgements count
 * @param completeGeneration the generation whose subtasks acknowledged {@code lastComplete}: its
 *                      snapshots are kept under it
 */
record CheckpointRecord(
        String owner,
        long version,
        List<SubtaskId> subtasks,
        long lastTriggered,
        long pending,
        long triggeredAt,
        long lastComplete,
        long updated,
        long generation,
        long completeGeneration) {

    private static final int FORMAT = 1;

    CheckpointRecord {
        subtasks = List.copyOf(subtasks);
    }

    /** A job never seen before. */
    static CheckpointRecord begin(String owner, List<SubtaskId> subtasks, long now) {
        return new CheckpointRecord(
                owner, 1, subtasks, 0, Checkpoints.NONE, now, Checkpoints.NONE, now, generationOf(subtasks), 0);
    }

    /** The job starts again under {@code owner}: the checkpoint in progress is dropped, the numbering goes on. */
    CheckpointRecord begunAgain(String owner, List<SubtaskId> subtasks, long now) {
        return new CheckpointRecord(
                owner,
                version + 1,
                subtasks,
                lastTriggered,
                Checkpoints.NONE,
                now,
                lastComplete,
                now,
                generationOf(subtasks),
                completeGeneration);
    }

    /** Checkpoint {@code lastTriggered + 1} starts. */
    CheckpointRecord triggered(long now) {
        return new CheckpointRecord(
                owner,
                version + 1,
                subtasks,
                lastTriggered + 1,
                lastTriggered + 1,
                now,
                lastComplete,
                now,
                generation,
                completeGeneration);
    }

    /** The checkpoint in progress is complete. */
    CheckpointRecord completed(long now) {
        if (pending == Checkpoints.NONE) {
            throw new IllegalStateException("No checkpoint in progress");
        }
        return new CheckpointRecord(
                owner,
                version + 1,
                subtasks,
                lastTriggered,
                Checkpoints.NONE,
                triggeredAt,
                pending,
                now,
                generation,
                generation);
    }

    /** The checkpoint in progress will never complete. */
    CheckpointRecord aborted(long now) {
        return new CheckpointRecord(
                owner,
                version + 1,
                subtasks,
                lastTriggered,
                Checkpoints.NONE,
                triggeredAt,
                lastComplete,
                now,
                generation,
                completeGeneration);
    }

    /**
     * Whether the states kept for {@code checkpoint} by subtasks of generation {@code generation}
     * are of no use any more: older than the last complete checkpoint, of a checkpoint that was
     * dropped, or written by a generation whose acknowledgements did not count.
     */
    boolean obsolete(long checkpoint, long generation) {
        if (checkpoint == lastComplete) {
            return generation != completeGeneration;
        }
        if (checkpoint == pending) {
            return generation != this.generation;
        }
        return checkpoint < lastComplete || checkpoint <= lastTriggered;
    }

    /** The generation of {@code subtasks}, all of one. */
    private static long generationOf(List<SubtaskId> subtasks) {
        long generation = subtasks.isEmpty() ? 0 : subtasks.getFirst().generation();
        for (SubtaskId s : subtasks) {
            if (s.generation() != generation) {
                throw new IllegalArgumentException("Subtasks of several generations: " + subtasks);
            }
        }
        return generation;
    }

    byte[] encode(String job) {
        ByteArrayOutputStream bytes = new ByteArrayOutputStream(64 + 8 * subtasks.size());
        try (DataOutputStream out = new DataOutputStream(bytes)) {
            out.writeByte(FORMAT);
            out.writeUTF(job);
            out.writeUTF(owner);
            out.writeLong(version);
            out.writeInt(subtasks.size());
            for (SubtaskId s : subtasks) {
                if (!s.job().equals(job) || s.generation() != generation) {
                    throw new IllegalArgumentException(s + " is not a subtask of " + job);
                }
                out.writeInt(s.operator());
                out.writeInt(s.index());
            }
            out.writeLong(lastTriggered);
            out.writeLong(pending);
            out.writeLong(triggeredAt);
            out.writeLong(lastComplete);
            out.writeLong(updated);
            out.writeLong(generation);
            out.writeLong(completeGeneration);
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
        return bytes.toByteArray();
    }

    static CheckpointRecord decode(byte[] bytes) {
        try (DataInputStream in = new BoundedInput(bytes)) {
            int format = in.readUnsignedByte();
            if (format != FORMAT) {
                throw new IllegalStateException("Unknown checkpoint record format " + format);
            }
            String job = in.readUTF();
            String owner = in.readUTF();
            long version = in.readLong();
            int n = BoundedInput.count(in, 8);
            int[] places = new int[2 * n];
            for (int i = 0; i < places.length; i++) {
                places[i] = in.readInt();
            }
            long lastTriggered = in.readLong();
            long pending = in.readLong();
            long triggeredAt = in.readLong();
            long lastComplete = in.readLong();
            long updated = in.readLong();
            long generation = in.readLong();
            long completeGeneration = in.readLong();
            List<SubtaskId> subtasks = new ArrayList<>(n);
            for (int i = 0; i < n; i++) {
                subtasks.add(new SubtaskId(job, places[2 * i], places[2 * i + 1], generation));
            }
            return new CheckpointRecord(
                    owner,
                    version,
                    subtasks,
                    lastTriggered,
                    pending,
                    triggeredAt,
                    lastComplete,
                    updated,
                    generation,
                    completeGeneration);
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }
}

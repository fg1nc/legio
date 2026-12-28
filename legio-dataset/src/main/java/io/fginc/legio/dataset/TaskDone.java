package io.fginc.legio.dataset;

import io.fginc.legio.Member;
import io.fginc.legio.engine.Fields;
import java.io.DataInput;
import java.io.DataOutput;
import java.io.IOException;

/**
 * A partition of a stage that a task computed and the job counts on.
 *
 * @param member   who ran it; for a shuffle stage, the member that keeps the map output
 * @param attempt  the run whose output counts (see {@link ShuffleStore.OutputId})
 * @param sizes    for a shuffle stage, the size of the output's block of each reduce partition: a hint
 *                 for placement, known to the coordinator that received it and not kept in the job's
 *                 state, so that the state stays small; empty when unknown
 * @param result   for the result stage, where the partition's part of the result is
 *                 ({@link ResultStore}); {@code null} otherwise
 * @param sideData what the runtime returned for the job's submitter, {@code null} for nothing
 */
public record TaskDone(Member member, long attempt, long[] sizes, ResultStore.Part result, byte[] sideData) {

    /** Writes it for the job's state, without {@link #sizes}. */
    void write(DataOutput out) throws IOException {
        Fields.writeMember(out, member);
        out.writeLong(attempt);
        ResultStore.write(out, result);
        Fields.writeBytes(out, sideData);
    }

    static TaskDone read(DataInput in) throws IOException {
        return new TaskDone(
                Fields.readMember(in), in.readLong(), new long[0], ResultStore.read(in), Fields.readBytes(in));
    }
}

package io.fginc.legio.operations;

import io.fginc.legio.api.Legio;
import java.io.IOException;
import java.util.List;

/** Revision-checked control and paged results of detached batches. */
public interface DetachedBatches {
    static DetachedBatches on(Legio member) {
        if (member.compute() instanceof DetachedBatches batches) return batches;
        throw new UnsupportedOperationException("Detached batches unavailable");
    }

    enum BatchAction {
        PAUSE,
        RESUME,
        CANCEL
    }

    /** The revision is opaque and belongs to one generation of this job. */
    record BatchView(String state, String revision, long start, long end, List<String> history) {
        public BatchView {
            history = List.copyOf(history);
        }
    }

    /** Values use the same textual projection as job results. Null is a successful value. */
    record BatchRow(long index, String value, String failure, String message) {}

    /** A detached batch result can project itself without sending executable code. */
    interface IndexedResult {
        BatchRow asRow();
    }

    /** Whether a durable batch goes on, and would still do so with one machine less. */
    enum Margin {
        /** One machine can stop: the batch goes on. */
        PROTECTED,
        /** The batch goes on, but would wait if one more machine stopped. */
        NO_MARGIN,
        /** Too few machines to save results: the batch waits. What is saved stays. */
        WAITING
    }

    /**
     * What keeps the results of the durable batches, as one member sees it.
     *
     * @param copies copies each saved result must have on disk
     * @param incomplete partitions of the cluster still without all their copies
     * @param voters fixed voters of the cluster
     * @param absent voters that do not answer, by node id
     * @param machines distinct machines that keep data
     */
    record Protection(int copies, int incomplete, int voters, List<String> absent, int machines) {
        public Protection {
            absent = List.copyOf(absent);
        }

        /** Machines that can still stop, or a negative count when the batches wait for some to come back. */
        public int spare() {
            // A majority of the voters decides, and each result needs two machines.
            int spare = Math.min(voters - absent.size() - (voters / 2 + 1), machines - 2);
            return incomplete > 0 ? Math.min(spare, 0) : spare;
        }

        public Margin margin() {
            int spare = spare();
            return spare < 0 ? Margin.WAITING : spare == 0 ? Margin.NO_MARGIN : Margin.PROTECTED;
        }
    }

    /**
     * How far a durable batch is and what a failure would cost now. Every count is a number of indices.
     *
     * @param state as in {@link BatchView}
     * @param owner member that computes it, or null
     * @param attempt attempts so far, counting this one
     * @param end upper bound, excluded
     * @param saved results on disk, failures included: a stop does not lose them
     * @param unsaved computed but only in the memory of the owner, or -1 when the owner does not answer
     * @param failed saved indices whose computation threw
     * @param redone computed again after an interruption, at most: what the interrupted attempt had computed
     *     is lost with it
     * @param written copied to the output map, which starts after the last index, or -1 as for {@code unsaved}
     * @param savedAt last time results reached the disk, in epoch milliseconds, or 0
     */
    record DurableProgress(
            String id,
            String state,
            String owner,
            long attempt,
            long start,
            long end,
            long saved,
            long unsaved,
            long failed,
            long redone,
            long written,
            long savedAt,
            String output,
            Protection protection) {}

    /** Progress of a durable batch this caller may read, or null when the job is not one. */
    DurableProgress durableProgress(String id) throws IOException, InterruptedException;

    /** Open an authorized detached batch. */
    BatchView batch(String id) throws IOException, InterruptedException;

    /** Read up to 256 completed rows starting at an absolute index. */
    List<BatchRow> batchPage(String id, String revision, long index, int limit)
            throws IOException, InterruptedException;

    /** Apply one conditional transition or reject the outdated view. */
    BatchView controlBatch(String id, String revision, BatchAction action) throws IOException, InterruptedException;
}

package io.fginc.legio.compute;

import io.fginc.legio.*;

/**
 * Where the final result of a detached job goes. The job turns {@code SUCCEEDED} only once
 * {@link #publish} has returned, in the same write that records what it returned: a result that
 * cannot be stored fails the job, and a success always has its result.
 *
 * <p>An attempt may publish and then lose to a cancellation, or be replayed after its member left:
 * {@link #publish} must accept the same {@code generation} again, and a stored value is valid only when the
 * job's entry refers to it.
 */
interface JobResults {
    /** Serialized result budget for a published job. */
    int LIMIT = 256 * 1024;

    /** Keeps the serialized result in the job's entry: for small values. */
    JobResults INLINE = new JobResults() {
        @Override
        public byte[] publish(String id, String generation, byte[] result) {
            return result;
        }

        @Override
        public byte[] read(String id, String generation, byte[] kept) {
            return kept;
        }
    };

    /**
     * Stores the serialized result, {@code null} for a job that returned {@code null}. Runs on a thread of
     * its own, on the member that ran the last step.
     *
     * @param generation the submission, unique even when an identifier is used again after its removal
     * @return what the job's entry keeps: the result itself, or a reference to it
     * @throws Exception to fail the job
     */
    byte[] publish(String id, String generation, byte[] result) throws Exception;

    /**
     * The serialized result, from what {@link #publish} returned. The publisher also reads it back
     * to verify the write. A client read has already passed the access check.
     */
    byte[] read(String id, String generation, byte[] kept);
}

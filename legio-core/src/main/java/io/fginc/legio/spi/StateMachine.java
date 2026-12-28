package io.fginc.legio.spi;

import java.util.function.Supplier;

/**
 * What a Raft group replicates: every CP member of the group holds one instance and applies the same
 * committed commands in the same order, so all instances go through the same states.
 *
 * <p><b>Determinism.</b> {@link #apply} must give the same result and the same next state on every
 * member, from the command and the arguments alone: no clock, no randomness, no I/O, no iteration
 * over an unordered collection whose order may differ between JVMs. Time-based behaviour (a session
 * that expires, a lock lease) reads {@code time}, the time of the log when the leader appended the entry
 * (carried on from leader to leader by their monotonic clocks, not a wall clock), which
 * is the same everywhere.
 *
 * <p><b>Threading.</b> The group calls the machine from one thread at a time. Calls must
 * not block: they run on the group's apply loop. The encoder returned by {@link #captureSnapshot}
 * runs separately and may only access detached state. Treat answer bytes as immutable: a machine
 * may retain them for retries and snapshots.
 *
 * <p><b>Errors.</b> A command that the state refuses (wrong owner, missing key) is not an exception:
 * encode the refusal in the returned bytes. A command whose bytes are not a command of this machine
 * (unknown type, cut short, trailing bytes, a length beyond the end) is refused by {@link #check}: the
 * leader does not append it, and a copy that meets one in its log (from a faulty or forged leader) skips it and answers {@link ConsensusGroup.Refused}, the same on every
 * copy. {@code apply} is only called with commands {@code check} accepts; an exception it throws is a
 * bug, logged as an error. Since {@code apply} is deterministic, every copy meets it on the same
 * entry: the command's submitter gets {@link ConsensusGroup.Refused} and the group goes on with the next
 * entry, on every copy and again when a copy replays its log. Whatever the command changed before it
 * threw stays, the same everywhere: {@code apply} should validate before it changes anything.
 */
public interface StateMachine {

    /**
     * Applies a committed command and returns the answer for the member that submitted it.
     *
     * @param index   the log index of the command, strictly increasing
     * @param time    the time of the log, in milliseconds, when the leader appended the command: the
     *                time the leaders counted on their monotonic clocks, not a date; never smaller
     *                than the time of an earlier index
     * @param command the bytes given to {@link ConsensusGroup#submit}
     * @return the answer, given back by the future of {@code submit}; may be empty, never null
     */
    byte[] apply(long index, long time, byte[] command);

    /**
     * Checks that {@code command} is a whole, well-formed command of this machine, from its bytes
     * alone, never from the state.
     *
     * @throws IllegalArgumentException if it is not; any other runtime exception counts the same
     */
    void check(byte[] command);

    /**
     * Answers a read-only query on the current state, without changing it. The group calls it on the
     * leader once every command committed before the query arrived has been applied, so the answer is
     * linearizable.
     *
     * @return the answer, never null
     * @throws IllegalArgumentException if {@code query} is not a query of this machine (any runtime
     *     exception counts the same): the caller gets {@link ConsensusGroup.Refused}
     */
    byte[] query(byte[] query);

    /**
     * Answers {@code query} once the state it waits for is reached, null while it is not. The group
     * asks again on the leader after each entry it applies, until an answer or the end of the wait
     * given to {@link ConsensusGroup#watch}: a member learns a change without polling the log. Like {@link
     * #query}, it must not change the state. None by default.
     */
    default byte[] watch(byte[] query) {
        return null;
    }

    /** The whole state, for a snapshot: {@link #restore} on a fresh instance gives the same state. */
    default byte[] snapshot() {
        return captureSnapshot().get();
    }

    /**
     * Freezes this exact state under the group monitor. The returned encoder must produce the
     * same bytes as {@link #snapshot()} at this point, even when called later, outside the
     * monitor, concurrently with further changes. Share only immutable data with the live state.
     */
    Supplier<byte[]> captureSnapshot();

    /** Replaces the whole state by a snapshot taken with {@link #snapshot}. */
    void restore(byte[] snapshot);
}

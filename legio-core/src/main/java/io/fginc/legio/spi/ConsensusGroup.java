package io.fginc.legio.spi;

import java.time.Duration;
import java.util.concurrent.CompletableFuture;
import java.util.function.Supplier;

/// Ordered commands and linearizable reads of one replicated state machine.
/// After a timeout a command can still be applied. Give retries a stable identity.
public interface ConsensusGroup {
    /// Marks a definitive failure that cannot be resolved by resubmission.
    interface Refused {}

    /// Marks the failure of a call made on a member that has stopped: this call sent nothing. An earlier
    /// call with the same command may have applied. A call in progress when the member stops fails
    /// without this mark, and its command may be applied.
    interface Stopped {}

    /**
     * Appends {@code command} to the group's log; the future completes with what {@link
     * StateMachine#apply} returned, once a majority holds the entry and the leader applied it.
     */
    CompletableFuture<byte[]> submit(byte[] command);

    /**
     * Submits {@code command} as {@link #submit(byte[])} does, and sends {@code repeat} in its place as
     * soon as an earlier attempt of this same call may have been applied without an answer. A state
     * machine that remembers its answers for a bounded time tells by it a repetition it no longer knows
     * from a new command. The default sends {@code command} every time.
     *
     * @param repeat the same command, marked as repeated, no larger than {@code command}
     */
    default CompletableFuture<byte[]> submit(byte[] command, Supplier<byte[]> repeat) {
        return submit(command);
    }

    /**
     * Answers {@code query} with {@link StateMachine#query} on the leader, after the leader confirmed
     * it still leads and applied every command committed so far (linearizable read, no log entry).
     */
    CompletableFuture<byte[]> query(byte[] query);

    /**
     * Answers {@code query} with {@link StateMachine#watch} on the leader, as {@link #query} does,
     * but waits up to {@code wait} on the leader for the state machine to have an answer: the
     * future completes as soon as an applied command gives one, or with an empty answer after
     * {@code wait}. A member waits this way for a change made by others without asking again and
     * again. The wait counts in the operation timeout: keep it shorter.
     */
    CompletableFuture<byte[]> watch(byte[] query, Duration wait);
}

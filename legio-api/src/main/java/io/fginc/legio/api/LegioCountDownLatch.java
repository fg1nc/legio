package io.fginc.legio.api;

import java.time.Duration;

/**
 * A count shared by the whole cluster and kept by a majority of its CP members: the callers that wait go
 * on together once it reaches zero. Get it with {@link Legio#countDownLatch(String)}, the same way on a
 * member and on an HTTP client.
 *
 * <pre>{@code
 * var loaded = legio.countDownLatch("load-2026-12-31");
 * loaded.trySetCount(3);                          // before the three tasks start
 * // each task, once, when its work is done:
 * loaded.countDown();
 * // whoever needs the three results:
 * if (!loaded.await(Duration.ofMinutes(5))) {
 *     // a task is late, or its member died before it counted
 * }
 * }</pre>
 *
 * <p><b>Rounds.</b> A latch that nobody set has a count of zero, so {@link #await} returns {@code true} at
 * once: set the count before anyone waits. Setting the count opens a round, which ends when the count
 * reaches zero. Another round can then be opened under the same name. The rounds do not mix: a caller waits
 * for the end of the round it found open, even if the next one opens at once, and a {@code countDown} that was
 * delayed by a failure never counts in a later round than the one it found open.
 *
 * <p><b>Failures.</b> An operation needs a majority of the CP members. A change that got no answer in
 * time, or whose caller was interrupted, throws {@link UnknownOutcomeException}: it is applied once
 * or not at all, possibly shortly after the failure. Do not call {@code countDown} again then: if the first
 * call counted, the second would count for another party, and release the callers too early. Any other
 * {@link LegioException} means that nothing changed. The interrupt flag stays set.
 *
 * <p><b>Dead members.</b> The count belongs to nobody. What a member counted stays when it dies, and
 * nobody counts in its place: always give {@link #await} a limit that suits the work.
 */
public interface LegioCountDownLatch {
    /**
     * Opens a round of {@code count}, unless one is open.
     *
     * @param count how many {@link #countDown()} end the round, at least 1
     * @return whether this call opened the round; {@code false} when the count is not zero, which
     *     changes nothing
     * @throws IllegalArgumentException if {@code count} is less than 1
     * @throws UnknownOutcomeException  if the answer was lost
     */
    boolean trySetCount(int count);

    /**
     * Takes 1 from the count of the open round. At zero every caller that waits for this round goes on.
     * Does nothing when the count is already zero, which it never goes below.
     *
     * @throws UnknownOutcomeException if the answer was lost
     */
    void countDown();

    /**
     * What is left to count, 0 when no round is open.
     *
     * @throws LegioException if a majority does not answer in time
     */
    int getCount();

    /**
     * Waits until the count reaches zero. A change of leader meanwhile does not end the wait.
     *
     * @param timeout from 0 (answers at once) to 300 seconds
     * @return whether the round ended, or none was open; {@code false} once the time has passed
     * @throws IllegalArgumentException if the timeout is out of bounds
     * @throws InterruptedException     if the caller is interrupted before or while it waits
     * @throws LegioException           if a majority does not answer. This can come later than the
     *                                  timeout, by the time the cluster gives an operation
     */
    boolean await(Duration timeout) throws InterruptedException;
}

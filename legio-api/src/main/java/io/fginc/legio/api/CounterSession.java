package io.fginc.legio.api;

import java.io.IOException;

/**
 * A counter seen by one user. Whatever copy answers, each operation includes
 *
 * <ul>
 *   <li>every change this session made and got an answer for (read your writes),
 *   <li>every change an earlier operation of this session included (monotonic reads). The number itself can
 *       go down, when someone subtracts.
 * </ul>
 *
 * <p>Otherwise the operation changes nothing and throws {@link StaleReplicaException}. Changes of others may
 * still be on their way: a session makes no promise about them.
 *
 * <p>A change whose answer is lost may have been applied. The session neither sends it again nor counts it as
 * seen, and goes on: a later read may include it or not.
 *
 * <p>Threads can share a session, whose operations run one at a time. It holds no resource: there is nothing
 * to close, and it is forgotten with its object.
 *
 * <pre>{@code
 * CounterSession sales = legio.counter("sales").session();
 * sales.addAndGet(5);
 * try {
 *     show(sales.get());                 // includes the 5, even after a change of server
 * } catch (StaleReplicaException late) {
 *     sales.restart();                   // or try again later
 *     show(sales.get());
 * }
 * }</pre>
 */
public interface CounterSession extends Services.Counter {
    /**
     * Forgets what this session has seen, without contacting anyone: the next operation accepts any copy.
     * The counter keeps its total, and the changes already made stay. Waits for the operation in progress.
     */
    void restart();

    /**
     * A total and the changes it includes.
     *
     * @param observation opaque text to hand to a later operation, about a hundred characters for each
     *     process that has changed the counter
     */
    record Reading(long total, String observation) {}

    /**
     * One or several copies of a counter, which compare themselves with an earlier {@link Reading#observation()},
     * or {@code ""} to accept any copy. A copy that lacks a change of the observation refuses with
     * {@link StaleReplicaException}, before it changes anything.
     */
    interface Copy {
        Reading read(String observation) throws IOException, InterruptedException;

        /** The reading includes the change. */
        Reading add(long delta, String observation) throws IOException, InterruptedException;
    }

    /** A new session over these copies. Applications call {@link Services.Counter#session()}. */
    static CounterSession on(Copy copy) {
        return new ObservedCounter(copy);
    }
}

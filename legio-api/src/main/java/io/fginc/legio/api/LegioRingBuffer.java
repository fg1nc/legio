package io.fginc.legio.api;

import java.time.Duration;
import java.util.List;

/**
 * A bounded circular log. Each element gets a sequence, and stays readable by it until newer elements
 * take its place. Reading removes nothing: every reader keeps its own position and moves at its own pace.
 *
 * <pre>{@code
 * LegioRingBuffer<String> events = legio.ringBuffer("events", 1_000);
 * long position = LegioRingBuffer.OLDEST;
 * while (running) {
 *     try {
 *         var batch = events.read(position, 100, Duration.ofSeconds(30));
 *         batch.elements().forEach(element -> process(element.value()));
 *         position = batch.next();
 *     } catch (SequenceGoneException gone) {
 *         position = gone.resumeAt();     // elements were missed: decide what to do, then go on
 *     }
 * }
 * }</pre>
 *
 * <p><b>Sequences.</b> They only grow, and a sequence never names two elements, even after a change of
 * primary or a loss of data. They start at a large number taken from the clock of the primary, so keep the
 * clocks of the members synchronized to within a second. Consecutive elements
 * normally have consecutive sequences, but the numbers jump forward when the primary or its backups
 * change, and each time they complete a block of 65,536, which can come after a few elements. So do not count
 * elements by subtracting. Go from one position to the next with {@link Batch#next()}: it crosses a jump without
 * an error when nothing is known to be missing.
 *
 * <p><b>Writes.</b> Each write is sent once. After an {@link UnknownOutcomeException} the element may have
 * been added: adding it again can store it twice, under two sequences.
 *
 * <p><b>Cost.</b> The whole buffer is one entry, rewritten by each addition on the primary and sent to each
 * backup. Keep it to a few hundred small elements when additions are frequent.
 */
public interface LegioRingBuffer<E> {
    /** Largest capacity, and most elements in one {@link Batch}. */
    int MAX_CAPACITY = 10_000;

    /** Largest element, in bytes of UTF-8 once encoded. */
    int MAX_ELEMENT_BYTES = 1 << 20;

    /**
     * Most bytes the elements hold together, once encoded in UTF-8. An addition beyond it does what it does
     * in a buffer that has reached its capacity.
     */
    int MAX_BYTES = 4 << 20;

    /** Position of the oldest element kept, whatever its sequence. */
    long OLDEST = -1;

    /** What {@link #add(Object, Overflow)} answers instead of a sequence when it refuses the element. */
    long FULL = -1;

    /** What an addition does when there is no room left. */
    enum Overflow {
        /** Drops as many of the oldest elements as needed. */
        OVERWRITE_OLDEST,
        /**
         * Adds nothing and answers {@link #FULL}. Readers free no room: a full buffer refuses until an
         * addition overwrites.
         */
        REFUSE
    }

    /** One element with its sequence. */
    record Element<E>(long sequence, E value) {}

    /**
     * What a read found.
     *
     * @param elements in the order of their sequences
     * @param next     where to read next: after the last element, or the same position when there was none
     */
    record Batch<E>(List<Element<E>> elements, long next) {
        public Batch {
            elements = List.copyOf(elements);
        }
    }

    /**
     * The elements kept. An empty buffer has a head of 0, a tail of -1 and a size of 0.
     *
     * @param head sequence of the oldest element
     * @param tail sequence of the newest element
     * @param size number of elements. {@code tail - head} can be larger
     */
    record Bounds(long head, long tail, int size) {
        /** Position to read only what is added from now on. */
        public long next() {
            return tail + 1;
        }
    }

    String name();

    int capacity();

    /** Adds the element after the others, over the oldest ones when there is no room. Returns its sequence. */
    default long add(E element) {
        return add(element, Overflow.OVERWRITE_OLDEST);
    }

    /**
     * Adds the element after the others.
     *
     * @return its sequence, or {@link #FULL} when it was refused
     * @throws IllegalArgumentException if the element is larger than {@link #MAX_ELEMENT_BYTES}, or the buffer
     *                                  exists with another capacity
     */
    long add(E element, Overflow overflow);

    /**
     * Reads at once from a position: a sequence, {@link Batch#next()}, {@link Bounds#next()} or
     * {@link #OLDEST}. Position 0 stands before the first element ever added. The batch is empty when
     * nothing has been added there yet.
     *
     * @param max most elements to return, from 1 to {@link #MAX_CAPACITY}
     * @throws SequenceGoneException if elements from this position on are gone: overwritten, or lost in a failure
     */
    Batch<E> read(long from, int max);

    /**
     * Same, waiting for at least one element. An empty batch means that the time is up.
     *
     * @param timeout from 0 to 300 seconds
     */
    Batch<E> read(long from, int max, Duration timeout) throws InterruptedException;

    /**
     * The first element from this position on, {@code null} when it has not been added yet. Its sequence is
     * the one asked for, or a greater one after a jump.
     *
     * @throws SequenceGoneException as {@link #read(long, int)}
     */
    default Element<E> readOne(long from) {
        var elements = read(from, 1).elements();
        return elements.isEmpty() ? null : elements.get(0);
    }

    /** Same, waiting for the element. {@code null} means that the time is up. */
    default Element<E> readOne(long from, Duration timeout) throws InterruptedException {
        var elements = read(from, 1, timeout).elements();
        return elements.isEmpty() ? null : elements.get(0);
    }

    /** The oldest and newest sequences kept, read in one step. */
    Bounds bounds();
}

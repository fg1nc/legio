package io.fginc.legio.api;

import java.util.List;

/**
 * An ordered list shared by the cluster. It accepts duplicates, and gives access by index, from 0 to
 * {@code size() - 1}.
 *
 * <pre>{@code
 * LegioList<String> steps = legio.list("steps");
 * steps.add("unload");
 * steps.add(0, "open");
 * String cursor = null;
 * do {
 *     var page = steps.page(cursor, 500);
 *     page.elements().forEach(this::show);
 *     cursor = page.next();
 * } while (cursor != null);
 * }</pre>
 *
 * <p><b>Indexes.</b> Each operation is one atomic step on the primary of the list, and the writes of all
 * callers follow one order. An index designates an element of the list as it is at this moment: an insertion or a
 * removal by someone else since your last call moves the elements after it. {@link #set} and {@link #remove}
 * return the element they took away, so that you can check it.
 *
 * <p><b>Writes.</b> Each write is sent once. After an {@link UnknownOutcomeException} it took place once or not
 * at all. Repeating it can add an element twice or remove two of them: read the list first.
 *
 * <p><b>Cost.</b> The whole list is one entry, rewritten by each write on the primary and sent to each backup.
 * Keep it to a few hundred small elements when writes are frequent.
 *
 * <p>This is no {@link List}: most of its methods would make one call per element, or copy everything. For a
 * copy, read {@code page(null, MAX_SIZE).elements()}.
 */
public interface LegioList<E> {
    /** Most elements a list holds, and most elements in one {@link Page}. */
    int MAX_SIZE = 10_000;

    /** Most bytes the elements hold together, once encoded in UTF-8. */
    int MAX_BYTES = 1 << 20;

    /**
     * Consecutive elements.
     *
     * @param next the cursor of the following page, {@code null} after the last element. An opaque text made of
     *             URL-safe characters, valid on any member or client of the same cluster
     */
    record Page<E>(List<E> elements, String next) {
        public Page {
            elements = List.copyOf(elements);
        }

        public boolean hasNext() {
            return next != null;
        }
    }

    String name();

    /**
     * Adds the element at the end.
     *
     * @return its index at this moment
     * @throws IllegalStateException if the list would exceed {@link #MAX_SIZE} or {@link #MAX_BYTES}. Nothing
     *                               was changed
     */
    int add(E element);

    /**
     * Inserts the element before the one at this index, or at the end when the index is the size.
     *
     * @throws IndexOutOfBoundsException if the index is negative or greater than the size. Nothing was changed
     * @throws IllegalStateException     as {@link #add(Object)}
     */
    void add(int index, E element);

    /** @throws IndexOutOfBoundsException if the list has no such index */
    E get(int index);

    /**
     * Replaces the element at this index and returns the one it was.
     * A codec reads it after the change: if it fails, the caller gets its exception and the change is made.
     *
     * @throws IndexOutOfBoundsException if the list has no such index. Nothing was changed
     * @throws IllegalStateException     if the list would exceed {@link #MAX_BYTES}. Nothing was changed
     */
    E set(int index, E element);

    /**
     * Removes the element at this index and returns it. The following ones move down by one.
     * A codec reads it after the change: if it fails, the caller gets its exception and the element is gone.
     *
     * @throws IndexOutOfBoundsException if the list has no such index. Nothing was changed
     */
    E remove(int index);

    int size();

    /**
     * Reads the list in several calls, from its first element.
     *
     * <p>Between two pages, an element added at the end is seen, and a replaced element is seen before or after its
     * change. A page never skips nor repeats an element: when others have moved, the read fails. One page is
     * always read in one step, so a limit of {@link #MAX_SIZE} gives the whole list at one moment.
     *
     * @param cursor {@code null} for the first page, then {@link Page#next()}
     * @param limit  most elements to return, from 1 to {@link #MAX_SIZE}
     * @throws java.util.ConcurrentModificationException if, since the previous page, an element was inserted
     *     before the end or removed, or the list was written by another primary. Start again from {@code null}
     */
    Page<E> page(String cursor, int limit);
}

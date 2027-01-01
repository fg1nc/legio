package io.fginc.legio.dataset;

import io.fginc.legio.dataset.api.Record;
import io.fginc.legio.engine.EngineHost.KeyValue;
import java.util.Arrays;
import java.util.Comparator;
import java.util.Iterator;
import java.util.List;
import java.util.NoSuchElementException;
import java.util.concurrent.ThreadLocalRandom;

/**
 * The entries of one partition of a map in the order of their keys, the same on every copy of the partition: a task
 * computed again on a backup must give the same output, element for element, and a round-robin shuffle sends each
 * element to the bucket of its rank.
 *
 * <p>Sorted as they are read, {@value #BLOCK} at a time: a task that stops early has not sorted the others. Reading them
 * all costs about one sort.
 */
final class KeyOrdered implements Iterator<Record> {

    private static final Comparator<KeyValue> ORDER = (a, b) -> Arrays.compareUnsigned(a.key(), b.key());

    static final int BLOCK = 256;

    private final KeyValue[] entries;
    private int next;
    /** The entries before it are in their place. */
    private int sorted;
    /** Ends of parts still to sort, the nearest last: each entry of a part comes before those of the next parts. */
    private int[] ends = new int[16];

    private int parts;

    /** @param entries distinct keys, in any order */
    KeyOrdered(List<KeyValue> entries) {
        this.entries = entries.toArray(KeyValue[]::new);
        ends[parts++] = this.entries.length;
    }

    @Override
    public boolean hasNext() {
        return next < entries.length;
    }

    @Override
    public Record next() {
        if (next == entries.length) {
            throw new NoSuchElementException();
        }
        if (next == sorted) {
            sortBlock();
        }
        KeyValue entry = entries[next];
        entries[next++] = null; // not kept longer than the task needs it
        return new Record(entry.key(), entry.value());
    }

    /** Puts at least one more entry in its place. */
    private void sortBlock() {
        int end = ends[--parts];
        while (end - sorted > BLOCK) {
            int middle = split(sorted, end);
            if (parts == ends.length) {
                ends = Arrays.copyOf(ends, 2 * parts);
            }
            ends[parts++] = end;
            end = middle;
        }
        Arrays.sort(entries, sorted, end, ORDER);
        sorted = end;
    }

    /** Moves the entries of {@code [from, to)} so that those before the index returned, strictly inside, come first. */
    private int split(int from, int to) {
        KeyValue pivot = entries[ThreadLocalRandom.current().nextInt(from, to - 1)];
        int low = from - 1;
        int high = to;
        while (true) {
            do {
                low++;
            } while (ORDER.compare(entries[low], pivot) < 0);
            do {
                high--;
            } while (ORDER.compare(entries[high], pivot) > 0);
            if (low >= high) {
                return high + 1;
            }
            KeyValue moved = entries[low];
            entries[low] = entries[high];
            entries[high] = moved;
        }
    }
}

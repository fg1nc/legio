package io.fginc.legio.dataset.api;

import java.util.Arrays;
import java.util.Iterator;

/**
 * Records in ascending order of their serialized keys ({@link #compare}), so that the records of one
 * key come one after the other. A shuffle store whose blocks are sorted returns its
 * records as one: a runtime can then combine each key as it streams by,
 * instead of holding every key of the partition at once.
 */
public interface SortedRecords extends Iterator<Record> {

    /** The order of keys: their bytes compared as unsigned, no key ({@code null}) first. */
    static int compare(byte[] a, byte[] b) {
        if (a == null || b == null) {
            return a == null ? (b == null ? 0 : -1) : 1;
        }
        return Arrays.compareUnsigned(a, b);
    }
}

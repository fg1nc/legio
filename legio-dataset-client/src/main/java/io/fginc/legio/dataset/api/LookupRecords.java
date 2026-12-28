package io.fginc.legio.dataset.api;

import java.util.Iterator;
import java.util.List;

/**
 * The records of a {@link JobPlan.BroadcastInput}, all of them in every task: found by key, or iterated like those of
 * another input.
 */
public interface LookupRecords extends Iterator<Record> {

    /** The values of {@code key}, in their order; none for a key that is not there. */
    List<byte[]> values(byte[] key);
}

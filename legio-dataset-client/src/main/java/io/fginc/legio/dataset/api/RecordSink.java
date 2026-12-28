package io.fginc.legio.dataset.api;

import java.io.IOException;

/**
 * Where a stage's pipeline puts what it produces: the records of a shuffle (a key is then
 * required: it chooses the partition) or the parts of the job's result.
 */
@FunctionalInterface
public interface RecordSink {

    /** Adds one record; {@code key} may be null only for the result. */
    void add(byte[] key, byte[] value) throws IOException;
}

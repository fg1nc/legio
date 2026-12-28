package io.fginc.legio.spi;

import java.io.DataInput;
import java.io.IOException;

/**
 * Wire identity of a message class. Ids are unique across the node: 1–9 net, 10–29 cluster,
 * 30–49 partition, 50–69 data,
 * 70–89 compute, 90–99 map events, 160–169 consensus.
 */
public record MessageType<T extends Message>(int id, Class<T> type, Reader<T> reader) {

    /**
     * Decodes a message body, or a field of one. The input holds the whole body in memory and
     * ends with it, so fields appended later can be read with a trailing-field reader.
     */
    @FunctionalInterface
    public interface Reader<T> {
        T read(DataInput in) throws IOException;
    }
}

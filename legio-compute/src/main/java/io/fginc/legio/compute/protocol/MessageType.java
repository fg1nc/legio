package io.fginc.legio.compute.protocol;

import java.io.DataInput;
import java.io.IOException;

/**
 * Wire identity of a message class. Ids are local to a single service.
 */
public record MessageType<T extends Message>(int id, Class<T> type, Reader<T> reader) {

    /**
     * Decodes a message body, or a field of one. The input holds the whole body in memory and
     * ends with it, so fields appended later can be read with the optional field reader.
     */
    @FunctionalInterface
    public interface Reader<T> {
        T read(DataInput in) throws IOException;
    }
}

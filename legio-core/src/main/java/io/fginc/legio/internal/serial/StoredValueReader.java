package io.fginc.legio.internal.serial;

import io.fginc.legio.api.LegioException;
import io.fginc.legio.spi.TypeSerializer;
import io.fginc.legio.spi.ValueRenderer;
import io.fginc.legio.spi.ValueRenderer.Group;
import java.nio.charset.StandardCharsets;

/// Decodes only the structure of records, enums and Java streams. Never load application classes
/// to inspect a value. Stream events rather than materializing an unbounded object tree.
final class StoredValueReader {
    private final ValueRenderer.Writer out = ValueRenderer.require().writer();
    private final DefaultSerializer serializer;
    private final ByteReader in;

    private StoredValueReader(DefaultSerializer serializer, byte[] bytes) {
        this.serializer = serializer;
        this.in = new ByteReader(serializer, bytes);
    }

    static String describe(DefaultSerializer serializer, byte[] bytes) {
        StoredValueReader text = new StoredValueReader(serializer, bytes);
        text.value(0);
        if (!text.in.atEnd()) {
            throw new LegioException(
                    "Corrupt value: " + (bytes.length - text.in.position()) + " bytes left after the value");
        }
        return text.out.result();
    }

    private void value(int depth) {
        if (depth > DefaultSerializer.MAX_DEPTH) {
            throw new LegioException("Corrupt value: nested more than " + DefaultSerializer.MAX_DEPTH + " levels deep");
        }
        int start = in.position();
        int id = in.readVarInt();
        if (id >= TypeSerializer.FIRST_APPLICATION_ID || id < 0) {
            registered(id, start, depth);
            return;
        }
        switch (id) {
            case DefaultSerializer.RECORD -> components(in.readString(), depth);
            case DefaultSerializer.ENUM -> out.enumeration(in.readString(), in.readString());
            case DefaultSerializer.LIST, DefaultSerializer.SET, DefaultSerializer.MAP -> {
                Group group = id == DefaultSerializer.MAP ? Group.MAP : Group.SEQUENCE;
                int size = in.readLength();
                out.begin(group, null);
                for (int i = 0; i < size; i++) {
                    if (i > 0) out.next();
                    value(depth + 1);
                    if (group == Group.MAP) {
                        out.mapValue();
                        value(depth + 1);
                    }
                }
                out.end(group);
            }
            case DefaultSerializer.OPTIONAL -> {
                if (peekNull()) {
                    in.readVarInt();
                    out.emptyOptional();
                } else {
                    out.begin(Group.OPTIONAL, null);
                    value(depth + 1);
                    out.end(Group.OPTIONAL);
                }
            }
            case DefaultSerializer.JAVA -> javaStream(in.readBytes());
            default -> {
                // Built-in scalars, with the serializer's own errors for sealed or unknown ids.
                in.skipTo(start);
                out.scalar(serializer.read(in));
            }
        }
    }

    /** {@code count, (name, length, value)*}, as {@code RecordCodec} writes them. */
    private void components(String type, int depth) {
        int count = in.readLength();
        out.begin(Group.RECORD, type);
        for (int c = 0; c < count; c++) {
            if (c > 0) out.next();
            out.component(in.readString());
            int length = in.readLength();
            int end = in.position() + length;
            value(depth + 1);
            if (in.position() != end) {
                throw new LegioException("Corrupt value: a record component is not " + length + " bytes long");
            }
        }
        out.end(Group.RECORD);
    }

    private void registered(int id, int start, int depth) {
        DefaultSerializer.Registration registration = serializer.registration(id);
        if (registration == null) {
            in.skipTo(start);
            serializer.read(in); // fails with the unknown id's message
            return;
        }
        Class<?> type = registration.type();
        if (type.isRecord()) {
            components(type.getName(), depth);
        } else if (type.isEnum()) {
            out.enumeration(type.getName(), in.readString());
        } else {
            out.custom(registration.codec().read(in));
        }
    }

    private boolean peekNull() {
        int start = in.position();
        boolean isNull = in.readVarInt() == DefaultSerializer.NULL;
        in.skipTo(start);
        return isNull;
    }

    /**
     * The class of a Java serialization stream holding one object: magic {@code ACED 0005}, then
     * {@code TC_OBJECT TC_CLASSDESC} and the class name in modified UTF-8. Never deserialized.
     */
    private void javaStream(byte[] stream) {
        String type = "?";
        if (stream.length > 8
                && (stream[0] & 0xFF) == 0xAC
                && (stream[1] & 0xFF) == 0xED
                && stream[4] == 0x73
                && stream[5] == 0x72) {
            int length = ((stream[6] & 0xFF) << 8) | (stream[7] & 0xFF);
            if (8 + length <= stream.length) {
                type = new String(stream, 8, length, StandardCharsets.UTF_8);
            }
        }
        out.javaStream(type, stream.length);
    }
}

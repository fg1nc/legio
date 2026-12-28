package io.fginc.legio.internal.serial;

import io.fginc.legio.api.LegioException;
import java.util.HashMap;
import java.util.Map;

/** An enum constant by name: constants may be added or reordered, not renamed or removed. */
final class EnumCodec implements Codec {

    private final Class<?> type;
    private final Map<String, Object> constants = new HashMap<>();

    EnumCodec(Class<?> type) {
        if (!type.isEnum()) {
            throw new IllegalArgumentException(type.getName() + " is not an enum");
        }
        this.type = type;
        for (Object constant : type.getEnumConstants()) {
            constants.put(((Enum<?>) constant).name(), constant);
        }
    }

    @Override
    public void write(Object value, ByteWriter out) {
        out.writeString(((Enum<?>) value).name());
    }

    @Override
    public Object read(ByteReader in) {
        String name = in.readString();
        Object constant = constants.get(name);
        if (constant == null) {
            throw new LegioException("Enum " + type.getName() + " has no constant " + name
                    + " (renamed or removed since the value was written?)");
        }
        return constant;
    }
}

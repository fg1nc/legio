package io.fginc.legio.internal.serial;

import io.fginc.legio.api.LegioException;
import io.fginc.legio.spi.Serializer;
import io.fginc.legio.spi.TypeSerializer;
import java.io.Serializable;
import java.lang.reflect.Modifier;
import java.math.BigDecimal;
import java.math.BigInteger;
import java.time.Duration;
import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.time.OffsetDateTime;
import java.time.Period;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.time.ZonedDateTime;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;

/**
 * Default {@link Serializer}: every value is a type id (variable-length int) followed by its body.
 *
 * <p>Built-in types, ids below {@link TypeSerializer#FIRST_APPLICATION_ID}: {@code null}, the
 * boxes of all primitives, String, byte[], UUID, BigInteger, BigDecimal, Instant, LocalDate,
 * LocalTime, LocalDateTime, OffsetDateTime, ZonedDateTime, Duration, Period, Optional, any List
 * (read back as ArrayList), Set (LinkedHashSet), Map (LinkedHashMap), any record and any enum.
 * Unregistered records and enums carry their class name, loaded on read with the thread context
 * class loader, then Legio's.
 *
 * <p>Then, in this order: a registered type (exact class; for an enum, its declaring class) is
 * written with its id; a built-in type with its own; a {@link Serializable} object with Java
 * serialization, unless it is turned off. Anything else is refused with an error naming the class.
 *
 * <p>Only a JVM that reads a value deserializes it: members store bytes and need no application
 * class. Records are rebuilt through their canonical constructor, without Java serialization.
 */
public final class DefaultSerializer implements Serializer {

    static final int NULL = 0;
    static final int STRING = 1;
    static final int INTEGER = 2;
    static final int LONG = 3;
    static final int BYTES = 4;
    static final int FALSE = 5;
    static final int TRUE = 6;
    static final int BYTE = 7;
    static final int SHORT = 8;
    static final int CHARACTER = 9;
    static final int FLOAT = 10;
    static final int DOUBLE = 11;
    static final int UUID_ = 12;
    static final int BIG_INTEGER = 13;
    static final int BIG_DECIMAL = 14;
    static final int INSTANT = 15;
    static final int LOCAL_DATE = 16;
    static final int LOCAL_TIME = 17;
    static final int LOCAL_DATE_TIME = 18;
    static final int OFFSET_DATE_TIME = 19;
    static final int ZONED_DATE_TIME = 20;
    static final int DURATION = 21;
    static final int PERIOD = 22;
    static final int LIST = 30;
    static final int SET = 31;
    static final int MAP = 32;
    static final int OPTIONAL = 33;
    static final int ENUM = 40;
    static final int RECORD = 41;
    /**
     * First byte of a map key stored with its affinity ({@link AffinityFrame}), never written by
     * this serializer: the frame is added and removed around it, by the map handle. Read directly,
     * such bytes get an error that says so.
     */
    public static final int AFFINITY = 61;

    /**
     * First byte of a value sealed by client-side encryption ({@code internal.crypto.MapCipher}),
     * never written by this serializer: a JVM that reads an encrypted map without its settings
     * gets an error that says so, instead of garbage.
     */
    public static final int SEALED = 62;

    /**
     * Flag bit in the second byte of a {@link #SEALED} value: its stored key is a protected key (an
     * HMAC of random-looking bytes), not a serialized key. Written by the encryption layer.
     */
    public static final int SEALED_KEY_PROTECTED = 1;

    /** True when {@code stored} is a sealed value whose stored key is a protected key. */
    public static boolean sealedWithProtectedKey(byte[] stored) {
        return stored.length > 1 && stored[0] == SEALED && (stored[1] & SEALED_KEY_PROTECTED) != 0;
    }

    static final int JAVA = 63;

    /**
     * Deepest nesting of values (collections, optionals, records, application types) read back:
     * deeper bytes are corrupt or hostile, and refused with an error instead of exhausting the
     * reading thread's stack.
     */
    static final int MAX_DEPTH = 256;

    private final Map<Class<?>, Registration> byClass = new HashMap<>();
    private final Map<Integer, Registration> byId = new HashMap<>();
    private final boolean javaSerialization;
    private final SerialFilter filter;
    private final ClassValue<RecordCodec> records = new ClassValue<>() {
        @Override
        protected RecordCodec computeValue(Class<?> type) {
            return new RecordCodec(type);
        }
    };
    private final ClassValue<EnumCodec> enums = new ClassValue<>() {
        @Override
        protected EnumCodec computeValue(Class<?> type) {
            return new EnumCodec(type);
        }
    };

    /**
     * @param typeSerializers   application serializers, one per id and per class
     * @param registeredTypes   records and enums written with the given id instead of their class name
     * @param javaSerialization whether {@link Serializable} objects without a compact form are written
     *                          and read with Java serialization; off, they are refused both ways
     * @param filter            the classes Java deserialization accepts
     * @throws IllegalArgumentException on an id below {@link TypeSerializer#FIRST_APPLICATION_ID},
     *                                  an id or class registered twice, or a registered type that
     *                                  is not a record or enum
     */
    public DefaultSerializer(
            Collection<? extends TypeSerializer<?>> typeSerializers,
            Map<Class<?>, Integer> registeredTypes,
            boolean javaSerialization,
            SerialFilter filter) {
        this.javaSerialization = javaSerialization;
        this.filter = java.util.Objects.requireNonNull(filter, "filter");
        for (TypeSerializer<?> serializer : typeSerializers) {
            Class<?> type = serializer.type();
            if (type.isInterface() || Modifier.isAbstract(type.getModifiers())) {
                throw new IllegalArgumentException("TypeSerializer for " + type.getName()
                        + ": values are matched by exact class, so the type cannot be abstract or an interface");
            }
            register(new Registration(serializer.typeId(), type, adapt(serializer)));
        }
        registeredTypes.forEach((type, id) -> {
            if (type.isRecord()) {
                register(new Registration(id, type, new RecordCodec(type)));
            } else if (type.isEnum()) {
                register(new Registration(id, type, new EnumCodec(type)));
            } else {
                throw new IllegalArgumentException(
                        type.getName() + " is neither a record nor an enum: write a TypeSerializer for it");
            }
        });
    }

    /** As {@link #DefaultSerializer(Collection, Map, boolean, SerialFilter)} with the default allow list. */
    public DefaultSerializer(
            Collection<? extends TypeSerializer<?>> typeSerializers,
            Map<Class<?>, Integer> registeredTypes,
            boolean javaSerialization) {
        this(typeSerializers, registeredTypes, javaSerialization, SerialFilter.DEFAULT);
    }

    /** Built-in types only, Java serialization on. */
    public static DefaultSerializer withDefaults() {
        return new DefaultSerializer(List.of(), Map.of(), true);
    }

    @Override
    public byte[] toBytes(Object value) {
        ByteWriter out = new ByteWriter(this);
        write(value, out);
        return out.toByteArray();
    }

    @Override
    public Object fromBytes(byte[] bytes) {
        ByteReader in = new ByteReader(this, bytes);
        Object value = read(in);
        if (!in.atEnd()) {
            throw new LegioException(
                    "Corrupt value: " + (bytes.length - in.position()) + " bytes left after the value");
        }
        return value;
    }

    /**
     * Records, enums, collections and built-in types rendered from their stored structure, without
     * loading their classes: a node can show the maps of applications whose classes it lacks. Only
     * types registered on this JVM with a {@link TypeSerializer} are read by it and shown by their
     * {@code toString()}. Java-serialized values are never deserialized: their class name is shown.
     * See {@link StoredValueReader}.
     */
    @Override
    public String describe(byte[] bytes) {
        return StoredValueReader.describe(this, bytes);
    }

    /** The type registered with this id on this JVM, or {@code null}. */
    Registration registration(int id) {
        return byId.get(id);
    }

    void write(Object value, ByteWriter out) {
        if (value == null) {
            out.writeVarInt(NULL);
            return;
        }
        Registration registration = byClass.get(value instanceof Enum<?> e ? e.getDeclaringClass() : value.getClass());
        if (registration != null) {
            out.writeVarInt(registration.id());
            registration.codec().write(value, out);
            return;
        }
        switch (value) {
            case String s -> tagged(out, STRING).writeString(s);
            case Integer i -> tagged(out, INTEGER).writeInt(i);
            case Long l -> tagged(out, LONG).writeLong(l);
            case byte[] b -> tagged(out, BYTES).writeBytes(b);
            case Boolean b -> out.writeVarInt(b ? TRUE : FALSE);
            case Byte b -> tagged(out, BYTE).writeByte(b);
            case Short s -> tagged(out, SHORT).writeInt(s);
            case Character c -> tagged(out, CHARACTER).writeVarInt(c);
            case Float f -> tagged(out, FLOAT).writeFloat(f);
            case Double d -> tagged(out, DOUBLE).writeDouble(d);
            case UUID u -> {
                tagged(out, UUID_).writeFixedLong(u.getMostSignificantBits());
                out.writeFixedLong(u.getLeastSignificantBits());
            }
            case BigInteger b -> tagged(out, BIG_INTEGER).writeBytes(b.toByteArray());
            case BigDecimal b -> {
                tagged(out, BIG_DECIMAL).writeInt(b.scale());
                out.writeBytes(b.unscaledValue().toByteArray());
            }
            case Instant t -> {
                tagged(out, INSTANT).writeLong(t.getEpochSecond());
                out.writeInt(t.getNano());
            }
            case LocalDate d -> tagged(out, LOCAL_DATE).writeLong(d.toEpochDay());
            case LocalTime t -> tagged(out, LOCAL_TIME).writeLong(t.toNanoOfDay());
            case LocalDateTime t -> writeLocalDateTime(tagged(out, LOCAL_DATE_TIME), t);
            case OffsetDateTime t -> {
                writeLocalDateTime(tagged(out, OFFSET_DATE_TIME), t.toLocalDateTime());
                out.writeInt(t.getOffset().getTotalSeconds());
            }
            case ZonedDateTime t -> {
                writeLocalDateTime(tagged(out, ZONED_DATE_TIME), t.toLocalDateTime());
                out.writeInt(t.getOffset().getTotalSeconds());
                out.writeString(t.getZone().getId());
            }
            case Duration d -> {
                tagged(out, DURATION).writeLong(d.getSeconds());
                out.writeInt(d.getNano());
            }
            case Period p -> {
                tagged(out, PERIOD).writeInt(p.getYears());
                out.writeInt(p.getMonths());
                out.writeInt(p.getDays());
            }
            case Record r -> {
                tagged(out, RECORD).writeString(r.getClass().getName());
                records.get(r.getClass()).write(r, out);
            }
            case Enum<?> e -> {
                tagged(out, ENUM).writeString(e.getDeclaringClass().getName());
                out.writeString(e.name());
            }
            case List<?> list -> writeElements(tagged(out, LIST), list);
            case Set<?> set -> writeElements(tagged(out, SET), set);
            case Map<?, ?> map -> {
                int size = map.size();
                tagged(out, MAP).writeVarInt(size);
                int written = 0;
                for (Map.Entry<?, ?> entry : map.entrySet()) {
                    out.writeValue(entry.getKey());
                    out.writeValue(entry.getValue());
                    written++;
                }
                checkSize(map, size, written);
            }
            case Optional<?> o -> tagged(out, OPTIONAL).writeValue(o.orElse(null));
            case Serializable s when javaSerialization -> tagged(out, JAVA).writeBytes(JavaSerialization.serialize(s));
            case Serializable s ->
                throw new LegioException("Cannot serialize " + s.getClass().getName()
                        + ": no TypeSerializer is registered for it and Java serialization is off"
                        + " (LegioConfig.Builder.javaSerialization). Register a TypeSerializer, or use a record.");
            default ->
                throw new LegioException("Cannot serialize " + value.getClass().getName()
                        + ": register a TypeSerializer for it, use a record or an enum, or make it Serializable");
        }
    }

    Object read(ByteReader in) {
        int id = in.readVarInt();
        if (id >= TypeSerializer.FIRST_APPLICATION_ID || id < 0) {
            Registration registration = byId.get(id);
            if (registration == null) {
                throw new LegioException(
                        "Unknown type id " + Integer.toUnsignedString(id)
                                + ": register the type with this id on this JVM (LegioConfig.Builder.registerType or typeSerializer)");
            }
            return registration.codec().read(in);
        }
        return switch (id) {
            case NULL -> null;
            case STRING -> in.readString();
            case INTEGER -> in.readInt();
            case LONG -> in.readLong();
            case BYTES -> in.readBytes();
            case FALSE -> Boolean.FALSE;
            case TRUE -> Boolean.TRUE;
            case BYTE -> in.readByte();
            case SHORT -> (short) in.readInt();
            case CHARACTER -> (char) in.readVarInt();
            case FLOAT -> in.readFloat();
            case DOUBLE -> in.readDouble();
            case UUID_ -> new UUID(in.readFixedLong(), in.readFixedLong());
            case BIG_INTEGER -> new BigInteger(in.readBytes());
            case BIG_DECIMAL -> {
                int scale = in.readInt();
                yield new BigDecimal(new BigInteger(in.readBytes()), scale);
            }
            case INSTANT -> Instant.ofEpochSecond(in.readLong(), in.readInt());
            case LOCAL_DATE -> LocalDate.ofEpochDay(in.readLong());
            case LOCAL_TIME -> LocalTime.ofNanoOfDay(in.readLong());
            case LOCAL_DATE_TIME -> readLocalDateTime(in);
            case OFFSET_DATE_TIME -> OffsetDateTime.of(readLocalDateTime(in), ZoneOffset.ofTotalSeconds(in.readInt()));
            case ZONED_DATE_TIME -> {
                LocalDateTime local = readLocalDateTime(in);
                ZoneOffset offset = ZoneOffset.ofTotalSeconds(in.readInt());
                yield ZonedDateTime.ofLocal(local, ZoneId.of(in.readString()), offset);
            }
            case DURATION -> Duration.ofSeconds(in.readLong(), in.readInt());
            case PERIOD -> Period.of(in.readInt(), in.readInt(), in.readInt());
            case RECORD -> records.get(load(in.readString(), "record")).read(in);
            case ENUM -> enums.get(load(in.readString(), "enum")).read(in);
            case LIST -> readElements(in, new ArrayList<>());
            case SET -> readElements(in, new LinkedHashSet<>());
            case MAP -> {
                int size = in.readLength();
                Map<Object, Object> map = new LinkedHashMap<>();
                for (int i = 0; i < size; i++) {
                    map.put(in.readValue(), in.readValue());
                }
                yield map;
            }
            case OPTIONAL -> Optional.ofNullable(in.readValue());
            case AFFINITY ->
                throw new LegioException("The stored bytes are a map key with an affinity (io.fginc.legio.AffinityKey):"
                        + " read them through its map, which removes the placement header");
            case SEALED ->
                throw new LegioException("The stored value is encrypted: read it from a JVM where its map is"
                        + " encrypted (MapConfig.encrypted, StoragePolicy.encrypted) with its keys"
                        + " (LegioConfig.keyProvider)");
            case JAVA -> {
                if (!javaSerialization) {
                    throw new LegioException("The stored value was written with Java serialization, which is off"
                            + " on this JVM (LegioConfig.Builder.javaSerialization)");
                }
                yield JavaSerialization.deserialize(in.readBytes(), filter);
            }
            default ->
                throw new LegioException(
                        "Unknown built-in type id " + id + ": the value was written by another Legio version");
        };
    }

    private void register(Registration registration) {
        int id = registration.id();
        if (id < TypeSerializer.FIRST_APPLICATION_ID) {
            throw new IllegalArgumentException(
                    "Type id " + id + " of " + registration.type().getName() + " is reserved: application ids start at "
                            + TypeSerializer.FIRST_APPLICATION_ID);
        }
        Registration sameId = byId.putIfAbsent(id, registration);
        if (sameId != null) {
            throw new IllegalArgumentException("Type id " + id + " given to both "
                    + sameId.type().getName() + " and " + registration.type().getName());
        }
        if (byClass.putIfAbsent(registration.type(), registration) != null) {
            throw new IllegalArgumentException(registration.type().getName() + " is registered twice");
        }
    }

    private static <T> Codec adapt(TypeSerializer<T> serializer) {
        return new Codec() {
            @Override
            public void write(Object value, ByteWriter out) {
                serializer.write(serializer.type().cast(value), out);
            }

            @Override
            public Object read(ByteReader in) {
                return serializer.read(in);
            }
        };
    }

    private static ByteWriter tagged(ByteWriter out, int id) {
        out.writeVarInt(id);
        return out;
    }

    private static void writeLocalDateTime(ByteWriter out, LocalDateTime value) {
        out.writeLong(value.toLocalDate().toEpochDay());
        out.writeLong(value.toLocalTime().toNanoOfDay());
    }

    private static LocalDateTime readLocalDateTime(ByteReader in) {
        return LocalDateTime.of(LocalDate.ofEpochDay(in.readLong()), LocalTime.ofNanoOfDay(in.readLong()));
    }

    private static void writeElements(ByteWriter out, Collection<?> elements) {
        int size = elements.size();
        out.writeVarInt(size);
        int written = 0;
        for (Object element : elements) {
            out.writeValue(element);
            written++;
        }
        checkSize(elements, size, written);
    }

    private static void checkSize(Object collection, int size, int written) {
        if (written != size) {
            throw new LegioException("A " + collection.getClass().getName() + " changed while it was serialized");
        }
    }

    private static <C extends Collection<Object>> C readElements(ByteReader in, C elements) {
        int size = in.readLength();
        for (int i = 0; i < size; i++) {
            elements.add(in.readValue());
        }
        return elements;
    }

    /** A record or enum class named in the bytes: thread context class loader first, then Legio's. */
    private static Class<?> load(String name, String kind) {
        Class<?> type = null;
        ClassLoader context = Thread.currentThread().getContextClassLoader();
        if (context != null) {
            try {
                type = Class.forName(name, false, context);
            } catch (ClassNotFoundException ignored) {
                // try Legio's loader below
            }
        }
        if (type == null) {
            try {
                type = Class.forName(name, false, DefaultSerializer.class.getClassLoader());
            } catch (ClassNotFoundException e) {
                throw new LegioException(
                        "Cannot read a stored " + kind + ": class " + name
                                + " is not found by the thread context class loader nor by Legio's",
                        e);
            }
        }
        if (kind.equals("record") ? !type.isRecord() : !type.isEnum()) {
            throw new LegioException("Cannot read a stored " + kind + ": " + name + " is not a " + kind);
        }
        return type;
    }

    record Registration(int id, Class<?> type, Codec codec) {}
}

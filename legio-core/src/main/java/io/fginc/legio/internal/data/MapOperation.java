package io.fginc.legio.internal.data;

import io.fginc.legio.internal.net.Wire;
import io.fginc.legio.internal.partition.Floors;
import io.fginc.legio.internal.time.HybridClock;
import io.fginc.legio.spi.EntryCommand;
import io.fginc.legio.spi.Expiry;
import io.fginc.legio.spi.ServiceDirectory.Capability;
import io.fginc.legio.spi.Versioned;
import java.io.DataInput;
import java.io.DataOutput;
import java.io.IOException;
import java.util.Arrays;

/**
 * One single-key operation on a map, executed on the key's primary.
 *
 * <p>{@link #apply} is a pure function of the current entry: no network, no lock, no clock read.
 * Routing, locking, replication and retries are handled once, around it, by {@link MapService}.
 * Adding an operation means adding a record here and a code in {@link #read}.
 */
public sealed interface MapOperation {

    /** Time to live argument of a write that takes the map's default. */
    long DEFAULT_TTL = -1;

    /** Max idle argument of a write that takes the map's. */
    long DEFAULT_IDLE = -1;

    /**
     * What an operation did.
     *
     * @param written the entry to store and replicate, or {@code null} when nothing changes
     * @param value   value returned to the caller (often the previous value)
     * @param flag    boolean returned to the caller (found, applied...)
     */
    record Outcome(Versioned written, byte[] value, boolean flag) {
        static Outcome read(byte[] value, boolean flag) {
            return new Outcome(null, value, flag);
        }
    }

    /**
     * Date, author and expiry rules given to the entry an operation writes.
     *
     * @param timestamp  hybrid logical clock timestamp, later than the current entry's
     * @param writer     id of the member executing the operation
     * @param defaultTtl the map's time to live in milliseconds, 0 for none
     * @param maxIdle    the map's max idle in milliseconds, 0 for none
     */
    record Stamp(long timestamp, String writer, long defaultTtl, long maxIdle) {

        /** A stamp for a map without expiry. */
        public Stamp(long timestamp, String writer) {
            this(timestamp, writer, 0, 0);
        }

        /** The entry writing {@code value} with the map's time to live; {@code null} writes a removal marker. */
        Versioned version(byte[] value) {
            return version(value, DEFAULT_TTL);
        }

        /**
         * The entry writing {@code value}, expiring {@code ttl} milliseconds after its write (0: never,
         * {@link #DEFAULT_TTL}: the map's default). The expiry counts from the physical part of the
         * timestamp, so every copy holds the same absolute instant.
         */
        Versioned version(byte[] value, long ttl) {
            return version(value, ttl, DEFAULT_IDLE);
        }

        /** Same, expiring too after {@code idle} ms without a read (0: never, {@link #DEFAULT_IDLE}: the map's). */
        Versioned version(byte[] value, long ttl, long idle) {
            if (value == null) {
                return new Versioned(null, timestamp, writer);
            }
            long effectiveIdle = idle == DEFAULT_IDLE ? maxIdle : idle;
            long effectiveTtl = ttl == DEFAULT_TTL ? defaultTtl : ttl;
            long written = HybridClock.physicalMillis(timestamp);
            long expiresAt = effectiveTtl == 0 ? 0 : written + Math.min(effectiveTtl, Long.MAX_VALUE - written);
            Expiry expiry = expiresAt == 0 && effectiveIdle == 0 ? Expiry.NONE : new Expiry(expiresAt, effectiveIdle);
            return new Versioned(value, timestamp, writer, expiry);
        }
    }

    /**
     * @param current the stored entry, possibly a removal marker (an expired entry is passed as the
     *                removal marker of its version); {@code null} if never stored
     * @param stamp   date and author of the entry the operation writes, if it writes one
     */
    Outcome apply(Versioned current, Stamp stamp);

    /** True for reads: on the primary they count as a hit or a miss and refresh the entry's last access. */
    default boolean isRead() {
        return false;
    }

    /**
     * True when running the operation again after an attempt whose answer was lost changes neither
     * the entry nor the answer: reads, and {@link Set}, whose answer no caller reads. The caller sends only
     * these again after a lost answer; for the others it reports an unknown outcome, since the lost
     * attempt may have applied and a second one would answer from the entry the first one wrote.
     */
    default boolean repeatable() {
        return isRead();
    }

    /**
     * True when running the operation twice leaves the entry as running it once: the
     * {@link #repeatable} ones, and {@link Delete}, whose second answer may differ. A batch sent
     * again after a lost answer is one of these; for the others the caller reports an unknown
     * outcome.
     */
    default boolean idempotent() {
        return repeatable();
    }

    /**
     * False for a write that keeps the value and only changes when it expires: it publishes no event
     * and does not reach the map's external store.
     */
    default boolean changesValue() {
        return true;
    }

    /** False for a change that the map's external store must not see: it is neither written there nor queued for it. */
    default boolean reachesStore() {
        return changesValue();
    }

    /** Whether an absent key is first loaded from the map's external store. */
    default boolean readsStore() {
        return true;
    }

    default String label() {
        return this instanceof Extension e
                ? e.command().getClass().getSimpleName()
                : getClass().getSimpleName();
    }

    byte code();

    void writeArguments(DataOutput out) throws IOException;

    static MapOperation read(byte code, DataInput in) throws IOException {
        return switch (code) {
            case Get.CODE -> new Get();
            case ContainsKey.CODE -> new ContainsKey();
            case Put.CODE -> new Put(Wire.readBytes(in), in.readLong(), in.readLong());
            case PutIfAbsent.CODE -> new PutIfAbsent(Wire.readBytes(in), in.readLong(), in.readLong());
            case Set.CODE -> new Set(Wire.readBytes(in), in.readLong(), in.readLong());
            case Replace.CODE -> new Replace(Wire.readBytes(in));
            case ReplaceIf.CODE -> new ReplaceIf(Wire.readBytes(in), Wire.readBytes(in));
            case ReplaceIf.TTL_CODE ->
                new ReplaceIf(Wire.readBytes(in), Wire.readBytes(in), in.readLong(), in.readLong());
            case SetTtl.CODE -> new SetTtl(in.readLong());
            case Remove.CODE -> new Remove();
            case RemoveIf.CODE -> new RemoveIf(Wire.readBytes(in));
            case Delete.CODE -> new Delete();
            case Process.CODE -> new Process(Wire.readBytes(in));
            case Extension.CODE -> Extension.readArguments(in);
            case Evict.CODE -> new Evict();
            case Transient.CODE -> Transient.readArguments(in);
            case Load.CODE -> new Load(in.readBoolean());
            default -> throw new IOException("unknown map operation " + code);
        };
    }

    // --- helpers shared by the operations -----------------------------------------------------

    /** The live value, or {@code null} when absent or removed. */
    private static byte[] live(Versioned current) {
        return current == null ? null : current.value();
    }

    // --- reads --------------------------------------------------------------------------------

    /** Value, flag = present. */
    record Get() implements MapOperation {
        static final byte CODE = 1;

        @Override
        public Outcome apply(Versioned current, Stamp stamp) {
            byte[] value = live(current);
            return Outcome.read(value, value != null);
        }

        @Override
        public boolean isRead() {
            return true;
        }

        @Override
        public byte code() {
            return CODE;
        }

        @Override
        public void writeArguments(DataOutput out) {}
    }

    /** Flag = present. */
    record ContainsKey() implements MapOperation {
        static final byte CODE = 2;

        @Override
        public Outcome apply(Versioned current, Stamp stamp) {
            return Outcome.read(null, live(current) != null);
        }

        @Override
        public boolean isRead() {
            return true;
        }

        @Override
        public byte code() {
            return CODE;
        }

        @Override
        public void writeArguments(DataOutput out) {}
    }

    // --- writes -------------------------------------------------------------------------------

    /**
     * Stores the value, expiring after {@code ttl} ms ({@link #DEFAULT_TTL}: the map's), or {@code idle} ms
     * without a read ({@link #DEFAULT_IDLE}: the map's); returns the previous one.
     */
    record Put(byte[] value, long ttl, long idle) implements MapOperation {
        static final byte CODE = 3;

        /** With the map's max idle. */
        public Put(byte[] value, long ttl) {
            this(value, ttl, DEFAULT_IDLE);
        }

        /** With the map's time to live and max idle. */
        public Put(byte[] value) {
            this(value, DEFAULT_TTL);
        }

        @Override
        public Outcome apply(Versioned current, Stamp stamp) {
            byte[] previous = live(current);
            return new Outcome(stamp.version(value, ttl, idle), previous, previous != null);
        }

        @Override
        public byte code() {
            return CODE;
        }

        @Override
        public void writeArguments(DataOutput out) throws IOException {
            Wire.writeBytes(out, value);
            out.writeLong(ttl);
            out.writeLong(idle);
        }
    }

    /** Stores the value if absent, expiring as with {@link Put}; flag = stored, value = the existing one otherwise. */
    record PutIfAbsent(byte[] value, long ttl, long idle) implements MapOperation {
        static final byte CODE = 4;

        /** With the map's max idle. */
        public PutIfAbsent(byte[] value, long ttl) {
            this(value, ttl, DEFAULT_IDLE);
        }

        /** With the map's time to live and max idle. */
        public PutIfAbsent(byte[] value) {
            this(value, DEFAULT_TTL);
        }

        @Override
        public Outcome apply(Versioned current, Stamp stamp) {
            byte[] existing = live(current);
            return existing == null
                    ? new Outcome(stamp.version(value, ttl, idle), null, true)
                    : Outcome.read(existing, false);
        }

        @Override
        public byte code() {
            return CODE;
        }

        @Override
        public void writeArguments(DataOutput out) throws IOException {
            Wire.writeBytes(out, value);
            out.writeLong(ttl);
            out.writeLong(idle);
        }
    }

    /** Stores the value, expiring as with {@link Put}; returns nothing, which spares sending the previous value back. */
    record Set(byte[] value, long ttl, long idle) implements MapOperation {
        static final byte CODE = 11;

        /** With the map's max idle. */
        public Set(byte[] value, long ttl) {
            this(value, ttl, DEFAULT_IDLE);
        }

        @Override
        public Outcome apply(Versioned current, Stamp stamp) {
            return new Outcome(stamp.version(value, ttl, idle), null, live(current) != null);
        }

        @Override
        public boolean repeatable() {
            return true;
        }

        @Override
        public boolean readsStore() {
            return false;
        }

        @Override
        public byte code() {
            return CODE;
        }

        @Override
        public void writeArguments(DataOutput out) throws IOException {
            Wire.writeBytes(out, value);
            out.writeLong(ttl);
            out.writeLong(idle);
        }
    }

    /** Stores the value if present; flag = replaced, value = the previous one. */
    record Replace(byte[] value) implements MapOperation {
        static final byte CODE = 5;

        @Override
        public Outcome apply(Versioned current, Stamp stamp) {
            byte[] existing = live(current);
            return existing != null ? new Outcome(stamp.version(value), existing, true) : Outcome.read(null, false);
        }

        @Override
        public byte code() {
            return CODE;
        }

        @Override
        public void writeArguments(DataOutput out) throws IOException {
            Wire.writeBytes(out, value);
        }
    }

    /** Stores the value if the current one equals {@code expected}; flag = replaced. Refused, gives the value found. */
    record ReplaceIf(byte[] expected, byte[] value, long ttl, long idle) implements MapOperation {
        static final byte CODE = 6;
        // A previous-generation primary must reject the operation rather than silently drop an explicit TTL.
        static final byte TTL_CODE = 13;

        /** With the map's max idle. */
        public ReplaceIf(byte[] expected, byte[] value, long ttl) {
            this(expected, value, ttl, DEFAULT_IDLE);
        }

        public ReplaceIf(byte[] expected, byte[] value) {
            this(expected, value, DEFAULT_TTL);
        }

        private boolean mapDefaults() {
            return ttl == DEFAULT_TTL && idle == DEFAULT_IDLE;
        }

        @Override
        public Outcome apply(Versioned current, Stamp stamp) {
            byte[] existing = live(current);
            return existing != null && Arrays.equals(existing, expected)
                    ? new Outcome(stamp.version(value, ttl, idle), null, true)
                    : Outcome.read(existing, false);
        }

        @Override
        public byte code() {
            return mapDefaults() ? CODE : TTL_CODE;
        }

        @Override
        public void writeArguments(DataOutput out) throws IOException {
            Wire.writeBytes(out, expected);
            Wire.writeBytes(out, value);
            if (!mapDefaults()) {
                out.writeLong(ttl);
                out.writeLong(idle);
            }
        }
    }

    /**
     * Keeps the value and its max idle, and makes it expire {@code ttl} ms from now (0: never); flag = the
     * key was present, else nothing changes. A new version of the entry, so that it reaches every copy and
     * restarts the idle time like any write.
     */
    record SetTtl(long ttl) implements MapOperation {
        static final byte CODE = 15;

        @Override
        public Outcome apply(Versioned current, Stamp stamp) {
            byte[] existing = live(current);
            return existing != null
                    ? new Outcome(stamp.version(existing, ttl, current.expiry().maxIdleMillis()), null, true)
                    : Outcome.read(null, false);
        }

        @Override
        public boolean changesValue() {
            return false;
        }

        @Override
        public byte code() {
            return CODE;
        }

        @Override
        public void writeArguments(DataOutput out) throws IOException {
            out.writeLong(ttl);
        }
    }

    /** Removes the key (leaves a removal marker); returns the previous value. */
    record Remove() implements MapOperation {
        static final byte CODE = 7;

        @Override
        public Outcome apply(Versioned current, Stamp stamp) {
            byte[] existing = live(current);
            return existing != null ? new Outcome(stamp.version(null), existing, true) : Outcome.read(null, false);
        }

        @Override
        public byte code() {
            return CODE;
        }

        @Override
        public void writeArguments(DataOutput out) {}
    }

    /**
     * Removes the key (leaves a removal marker) without sending the previous value back; flag =
     * it was present. Cheaper than {@link Remove} for large values.
     */
    record Delete() implements MapOperation {
        static final byte CODE = 10;

        @Override
        public Outcome apply(Versioned current, Stamp stamp) {
            return live(current) != null ? new Outcome(stamp.version(null), null, true) : Outcome.read(null, false);
        }

        @Override
        public boolean idempotent() {
            return true;
        }

        @Override
        public byte code() {
            return CODE;
        }

        @Override
        public void writeArguments(DataOutput out) {}
    }

    /** Removes the key if its value equals {@code expected}; flag = removed. Refused, gives the value found. */
    record RemoveIf(byte[] expected) implements MapOperation {
        static final byte CODE = 8;

        @Override
        public Outcome apply(Versioned current, Stamp stamp) {
            byte[] existing = live(current);
            return existing != null && Arrays.equals(existing, expected)
                    ? new Outcome(stamp.version(null), null, true)
                    : Outcome.read(existing, false);
        }

        @Override
        public byte code() {
            return CODE;
        }

        @Override
        public void writeArguments(DataOutput out) throws IOException {
            Wire.writeBytes(out, expected);
        }
    }

    // --- memory and external store ------------------------------------------------------------

    /**
     * Drops the entry from memory and leaves the external store, and what waits to be written there, as they
     * are; flag = the key was present. The entry becomes the removal marker of its own version, as an expired
     * one does: no older copy brings the value back, and any write after it wins.
     */
    record Evict() implements MapOperation {
        static final byte CODE = 16;

        @Override
        public Outcome apply(Versioned current, Stamp stamp) {
            return live(current) != null ? new Outcome(current.asRemoved(), null, true) : Outcome.read(null, false);
        }

        @Override
        public boolean idempotent() {
            return true;
        }

        @Override
        public boolean reachesStore() {
            return false;
        }

        @Override
        public boolean readsStore() {
            return false;
        }

        @Override
        public byte code() {
            return CODE;
        }

        @Override
        public void writeArguments(DataOutput out) {}
    }

    /**
     * Runs a {@link Set}, {@link PutIfAbsent} or {@link ReplaceIf} on what memory holds, without reading or
     * writing the external store: the value lives in the map only. A caller that loses the answer reports an
     * unknown outcome.
     */
    record Transient(MapOperation write) implements MapOperation {
        static final byte CODE = 17;

        public Transient {
            if (!(write instanceof Set || write instanceof PutIfAbsent || write instanceof ReplaceIf))
                throw new IllegalArgumentException("Not a transient write: " + write.label());
        }

        @Override
        public Outcome apply(Versioned current, Stamp stamp) {
            return write.apply(current, stamp);
        }

        @Override
        public boolean reachesStore() {
            return false;
        }

        @Override
        public boolean readsStore() {
            return false;
        }

        @Override
        public byte code() {
            return CODE;
        }

        @Override
        public void writeArguments(DataOutput out) throws IOException {
            out.writeByte(write.code());
            write.writeArguments(out);
        }

        static Transient readArguments(DataInput in) throws IOException {
            byte code = in.readByte();
            return switch (code) {
                case Set.CODE, PutIfAbsent.CODE, ReplaceIf.CODE, ReplaceIf.TTL_CODE ->
                    new Transient(MapOperation.read(code, in));
                default -> throw new IOException("not a transient write: " + code);
            };
        }
    }

    /**
     * Loads the key from the external store: when it is absent, or also over the value in memory with
     * {@code replace}; flag = the key is present in the end. {@link MapService} reads the store and settles the
     * value; a key the store lacks stays as it is. Refused on a map without a loader.
     */
    record Load(boolean replace) implements MapOperation {
        static final byte CODE = 18;

        @Override
        public Outcome apply(Versioned current, Stamp stamp) {
            return Outcome.read(null, live(current) != null);
        }

        @Override
        public boolean idempotent() {
            return true;
        }

        @Override
        public boolean reachesStore() {
            return false;
        }

        @Override
        public byte code() {
            return CODE;
        }

        @Override
        public void writeArguments(DataOutput out) throws IOException {
            out.writeBoolean(replace);
        }
    }

    // --- user code ----------------------------------------------------------------------------

    /**
     * Runs an entry processor on the key's primary, under the partition lock: the processor reads
     * the live value and may set or remove it, atomically. The members only see bytes: the
     * processor is code serialized by the API, turned back into code on the primary by the
     * {@link Maps.Processors} the API installed there. The backups receive the value it wrote,
     * never the processor.
     *
     * <p>Flag = the processor ran without exception, value = its serialized result; when it threw,
     * flag = false and value = the exception, serialized by {@link Maps.Processors#encodeError}.
     *
     * @param processor the serialized processor
     */
    record Process(byte[] processor) implements MapOperation {
        static final byte CODE = 12;

        /** Not callable: a processor runs through {@link #run}, with the code the primary prepared. */
        @Override
        public Outcome apply(Versioned current, Stamp stamp) {
            throw new IllegalStateException("An entry processor runs with its prepared code");
        }

        /**
         * Runs the prepared processor on the entry; any exception of the user code becomes the
         * outcome and writes nothing.
         */
        Outcome run(byte[] key, Versioned current, Stamp stamp, Maps.Processor code, Maps.Processors runtime) {
            byte[] value = live(current);
            Maps.Processed processed;
            try {
                processed = code.process(key, value);
            } catch (Exception | LinkageError e) {
                return Outcome.read(runtime.encodeError(e), false);
            }
            if (!processed.changed() || (processed.value() == null && value == null)) {
                return Outcome.read(processed.result(), true);
            }
            return new Outcome(stamp.version(processed.value(), processed.ttl()), processed.result(), true);
        }

        @Override
        public byte code() {
            return CODE;
        }

        @Override
        public void writeArguments(DataOutput out) throws IOException {
            Wire.writeBytes(out, processor);
        }
    }

    /// Only a locally installed provider can decode operations for its service.
    record Extension(Capability service, EntryCommand command) implements MapOperation {
        static final byte CODE = 14;
        private static final java.util.Map<Capability, EntryCommand.Provider> PROVIDERS =
                java.util.ServiceLoader.load(EntryCommand.Provider.class, MapOperation.class.getClassLoader()).stream()
                        .map(java.util.ServiceLoader.Provider::get)
                        .collect(java.util.stream.Collectors.toUnmodifiableMap(EntryCommand.Provider::service, p -> p));

        @Override
        public byte code() {
            return CODE;
        }

        @Override
        public boolean isRead() {
            return command.isRead();
        }

        @Override
        public Outcome apply(Versioned current, Stamp stamp) {
            return run(current, stamp, 0);
        }

        /** Runs the command on a primary that claimed the partition under {@code epoch}. */
        Outcome run(Versioned current, Stamp stamp, long epoch) {
            var primary = new EntryCommand.Primary(
                    stamp.timestamp(), stamp.writer() + "/" + epoch, Floors.incarnation(stamp.writer()));
            byte[] value = live(current);
            var result = command.apply(value, primary);
            if (isRead() && (result.written() != null || result.removed()))
                throw new IllegalStateException("Read attempted to write");
            boolean writes = result.written() != null || result.removed() && value != null;
            return new Outcome(writes ? stamp.version(result.written()) : null, result.value(), result.flag());
        }

        @Override
        public void writeArguments(DataOutput out) throws IOException {
            out.writeUTF(service.name());
            out.writeInt(service.version());
            out.writeByte(command.code());
            command.writeArguments(out);
        }

        static Extension readArguments(DataInput in) throws IOException {
            var service = new Capability(in.readUTF(), in.readInt());
            var provider = PROVIDERS.get(service);
            if (provider == null) throw new IOException("No entry command provider for " + service);
            return new Extension(service, provider.read(in.readByte(), in));
        }
    }
}

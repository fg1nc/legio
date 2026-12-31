package io.fginc.legio.spi;

import io.fginc.legio.spi.ServiceDirectory.Capability;
import java.io.DataInput;
import java.io.DataOutput;
import java.io.IOException;

/// Trusted, deterministic single-entry operation on the provider's own data namespace.
/// The primary applies it under the partition lock. No I/O, waits, re-entry or mutation of
/// the input bytes. Only the member assigns a version and replicates the updated value.
public interface EntryCommand {
    /// A null written value leaves the entry unchanged, unless `removed` asks to delete it. Deleting an
    /// absent entry does nothing.
    record Outcome(byte[] written, byte[] value, boolean flag, boolean removed) {
        public Outcome {
            if (removed && written != null) throw new IllegalArgumentException("Either written or removed");
        }

        public Outcome(byte[] written, byte[] value, boolean flag) {
            this(written, value, flag, false);
        }

        public static Outcome read(byte[] value, boolean flag) {
            return new Outcome(null, value, flag);
        }

        /// Deletes the entry, as the removal of a map entry does.
        public static Outcome removal(byte[] value, boolean flag) {
            return new Outcome(null, value, flag, true);
        }
    }

    record Reply(byte[] value, boolean flag) {}

    /// What the primary knows besides the entry.
    ///
    /// @param timestamp hybrid clock timestamp of this execution, later than the version of the entry:
    ///     milliseconds since 1970 in the upper 48 bits, a counter in the lower 16
    /// @param term names the time during which this member has been the primary with the same copies.
    ///     Another primary has another term, and so has this one after a change of copies
    /// @param since hybrid clock timestamp of the last destruction of the object, 0 when none is known.
    ///     Earlier than this execution, later than every write to the object destroyed
    record Primary(long timestamp, String term, long since) {
        public Primary(long timestamp, String term) {
            this(timestamp, term, 0);
        }
    }

    /// Reads can be replayed after a lost response. Writes cannot.
    default boolean isRead() {
        return false;
    }

    Outcome apply(byte[] current);

    /// Override to use what the primary knows. The outcome depends on the two arguments only.
    default Outcome apply(byte[] current, Primary primary) {
        return apply(current);
    }

    /// What the listeners of the entry receive for a write of this command. Either value may be null.
    record Change(byte[] before, byte[] after) {}

    /// The change to send to the listeners, both whole values by default. A command that touches a small part of
    /// a large value returns that part only, in the format its listeners read. Called on the primary under the
    /// partition lock, only when someone listens.
    default Change change(byte[] before, byte[] after) {
        return new Change(before, after);
    }

    byte code();

    void writeArguments(DataOutput out) throws IOException;

    /// A stateless decoder installed locally. Check variable lengths against BoundedInput.
    interface Provider {
        Capability service();

        EntryCommand read(byte code, DataInput in) throws IOException;
    }
}

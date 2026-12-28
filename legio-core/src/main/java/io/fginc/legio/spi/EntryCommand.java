package io.fginc.legio.spi;

import io.fginc.legio.spi.ServiceDirectory.Capability;
import java.io.DataInput;
import java.io.DataOutput;
import java.io.IOException;

/// Trusted, deterministic single-entry operation on the provider's own data namespace.
/// The primary applies it under the partition lock. No I/O, waits, re-entry or mutation of
/// the input bytes. Only the member assigns a version and replicates the updated value.
public interface EntryCommand {
    /// A null written value leaves the entry unchanged.
    record Outcome(byte[] written, byte[] value, boolean flag) {
        public static Outcome read(byte[] value, boolean flag) {
            return new Outcome(null, value, flag);
        }
    }

    record Reply(byte[] value, boolean flag) {}

    /// Reads can be replayed after a lost response. Writes cannot.
    default boolean isRead() {
        return false;
    }

    Outcome apply(byte[] current);

    byte code();

    void writeArguments(DataOutput out) throws IOException;

    /// A stateless decoder installed locally. Check variable lengths against BoundedInput.
    interface Provider {
        Capability service();

        EntryCommand read(byte code, DataInput in) throws IOException;
    }
}

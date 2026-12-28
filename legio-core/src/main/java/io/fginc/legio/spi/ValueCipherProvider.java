package io.fginc.legio.spi;

import java.util.Map;
import java.util.function.Consumer;

/// Creates the application-side cipher of one member. The member supplies the keys, the nonce
/// source and the framing of affinity keys. A storage-only member never loads the provider.
@FunctionalInterface
public interface ValueCipherProvider {
    /// Returns a thread-safe codec, with a fresh nonce from the supplied source for each seal.
    Codec create(KeyProvider keys, Consumer<byte[]> nonces, Affinity affinity);

    /// Requires a unique provider when application encryption is configured.
    static ValueCipherProvider load() {
        return Providers.require(ValueCipherProvider.class, "legio-crypto");
    }

    /// The member retains ownership of the serialized key format and placement rules.
    interface Affinity {
        /// Returns the affinity hash of a framed key, otherwise null.
        Integer hash(byte[] key);
        /// Reattaches the protected placement hash to the protected key.
        byte[] frame(int hash, byte[] key);
    }

    /// Thread-safe view of one encrypted map. Only stored bytes cross the storage boundary.
    interface Entries {
        /// When true, even a key-only listener needs sealed values to recover the key.
        boolean protectsKeys();

        /// Compute the stored key once and reuse it across reads and conditional writes.
        Binding bind(byte[] key);

        /// Decode one stored pair from an iteration or a page.
        Map.Entry<byte[], byte[]> open(byte[] storedKey, byte[] sealed);

        /// Recover the event key and return only the values requested by the listener.
        Change change(byte[] storedKey, byte[] oldValue, byte[] newValue, boolean includeValues);
    }

    /// One application key and its stored representation, scoped to a single operation.
    interface Binding {
        byte[] storedKey();

        byte[] seal(byte[] value);

        byte[] open(byte[] sealed);
    }

    record Change(byte[] key, byte[] oldValue, byte[] newValue) {}

    /// Operations on serialized bytes, before replication and after retrieval.
    interface Codec {
        /// Validates the configured keys before accepting any writes.
        void check();
        /// Binds the entry and event format to one encrypted map.
        Entries entries(String map, boolean protectKeys);
        /// Maps a serialized key to the same stored key on every member of this application.
        byte[] protectKey(String map, byte[] key);
        /// Seals a value bound to its map, stored key and key protection flag.
        byte[] seal(String map, byte[] storedKey, byte[] plain, boolean keyProtected);
        /// Authenticates before returning any plaintext. Invalid input must fail the read.
        byte[] open(String map, byte[] storedKey, byte[] sealed);
    }
}

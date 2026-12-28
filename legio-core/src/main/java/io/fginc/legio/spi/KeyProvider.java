package io.fginc.legio.spi;

import java.nio.file.Path;
import java.util.Map;
import java.util.Objects;
import javax.crypto.SecretKey;

/**
 * The secret keys of client-side encryption: values of encrypted maps and file trees are sealed
 * with AES-256-GCM in the JVM that writes them, before they leave it, and opened in the JVM that
 * reads them. The members that store them never see a key.
 *
 * <ul>
 *   <li>{@link #currentKeyId()} names the key new writes use. Each sealed value carries the id of
 *       its key, so after a rotation (a new current id, the old key kept) old values stay
 *       readable.</li>
 *   <li>{@link #key(String)} finds a key by id, to read.</li>
 *   <li>{@link #hmacKey()} protects map keys: an encrypted map stores HMAC-SHA256 of each key, the
 *       same on every JVM, so that placement and equality work without the plain key. It is never
 *       rotated: changing it makes every key already written unreachable.</li>
 * </ul>
 *
 * <p>Sources supplied by {@code legio-crypto}: {@link #fromEnvironment()}, {@link #fromKeyStore(Path, char[], String)} and
 * {@link #builder()} for keys the application gets itself (Vault, a KMS...). Key ids are 1 to 64
 * letters, digits, {@code .}, {@code _} or {@code -}; the built-in sources lower-case them, so
 * {@code LEGIO_KEY_K2026} and a keystore alias {@code k2026} name the same key.
 *
 * <p>An implementation is called on every operation of an encrypted map: it must answer from
 * memory, and be thread-safe. Keys are never logged nor sent over the network by Legio.
 */
public interface KeyProvider {

    /** Length of an AES-256 key, and the minimum length of the HMAC key, in bytes. */
    int KEY_BYTES = 32;

    /// {@return id of the key that encrypts new writes; {@link #key(String)} must know it}
    String currentKeyId();

    /// The 256-bit AES key with this id, or `null` when unknown.
    ///
    /// @param id identifier of the key to select
    /// @return the secret key for this identifier, or `null` if unknown
    SecretKey key(String id);

    /// {@return the key of HMAC-SHA256 over map keys, at least {@value #KEY_BYTES} bytes} Never rotated.
    SecretKey hmacKey();

    /// Optional factories for application keys. Storage-only members do not load these sources.
    interface Sources {
        KeyProvider environment(Map<String, String> env);

        KeyProvider keyStore(Path path, char[] password, String currentKeyId);

        Builder builder();
    }

    private static Sources sources() {
        return Providers.require(Sources.class, "legio-crypto");
    }

    /// [#fromEnvironment(Map)] on [System#getenv()].
    ///
    /// @return a provider initialized from the environment
    static KeyProvider fromEnvironment() {
        return fromEnvironment(System.getenv());
    }

    /// Keys from environment variables, read once:
    ///
    /// - `LEGIO_KEY_<id>`: a 32-byte key in base64 (`openssl rand -base64 32`), as
    ///       many as needed;
    /// - `LEGIO_KEY_CURRENT`: the id of the key for new writes;
    /// - `LEGIO_HMAC_KEY`: the HMAC key in base64, at least 32 bytes.
    ///
    /// @param env environment entries containing the key configuration
    /// @return a provider initialized from the environment
    /// @throws IllegalArgumentException when a variable is missing, is not base64, has the wrong
    ///                                  length, or the current id has no key; the message names the
    ///                                  variable, never its value
    static KeyProvider fromEnvironment(Map<String, String> env) {
        return sources().environment(Objects.requireNonNull(env, "env"));
    }

    /// Keys from a PKCS12 keystore, read once: each secret key entry is a key whose id is its alias, and
    /// the entry `hmac` is the HMAC key. The entries are protected by the store's password. Create one
    /// with `keytool -genseckey -storetype PKCS12 -keystore legio.p12 -keyalg AES -keysize 256 -alias k1`,
    /// and the same with `-alias hmac`.
    ///
    /// @param path path of the key store to open
    /// @param password password to open the store
    /// @param currentKeyId identifier used for new encrypted values
    /// @return a provider initialized from the named store
    /// @throws IllegalArgumentException when the store cannot be read, or lacks the current key or
    ///                                  the HMAC key, or a key has the wrong length
    static KeyProvider fromKeyStore(Path path, char[] password, String currentKeyId) {
        return sources()
                .keyStore(
                        Objects.requireNonNull(path, "path"),
                        Objects.requireNonNull(password, "password"),
                        Objects.requireNonNull(currentKeyId, "currentKeyId"));
    }

    /// Keys given by code, for instance fetched from Vault or a KMS at start.
    ///
    /// @return a builder for supplying key material programmatically
    static Builder builder() {
        return sources().builder();
    }

    /** Collects keys given by code; {@link #build()} checks them. */
    abstract class Builder {
        protected Builder() {}

        /// Adds the 32-byte AES key `id`. The bytes are copied.
        ///
        /// @param key key material to register with the provider
        /// @param id identifier of the key to select
        /// @return this builder for chaining
        public abstract Builder key(String id, byte[] key);

        /// The id of the key for new writes; it must be added with [#key].
        ///
        /// @param id identifier of the key to select
        /// @return this builder for chaining
        public abstract Builder current(String id);

        /// The HMAC key over map keys, at least 32 bytes. The bytes are copied.
        ///
        /// @param key key material to register with the provider
        /// @return this builder for chaining
        public abstract Builder hmacKey(byte[] key);

        ///
        ///
        /// @return a provider using the configured keys
        /// @throws IllegalArgumentException when a key is missing or has the wrong length
        public abstract KeyProvider build();
    }
}

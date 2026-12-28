package io.fginc.legio.crypto;

import io.fginc.legio.api.LegioException;
import io.fginc.legio.spi.KeyProvider;
import io.fginc.legio.spi.ValueCipherProvider;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.security.GeneralSecurityException;
import java.util.Arrays;
import java.util.Objects;
import java.util.function.Consumer;
import javax.crypto.AEADBadTagException;
import javax.crypto.Cipher;
import javax.crypto.Mac;
import javax.crypto.SecretKey;
import javax.crypto.spec.GCMParameterSpec;

/**
 * Seals and opens the values of encrypted maps, and protects their keys. Runs only in the JVM that
 * reads or writes: nothing here is sent but the sealed bytes and the protected keys.
 *
 * <p><b>Sealed value</b>, the bytes the members store:
 *
 * <pre>
 * version (1 byte, {@value #VERSION}) | flags (1 byte) | key id length (1 byte) | key id (ASCII)
 *   | nonce (12 random bytes) | AES-256-GCM ciphertext | tag (16 bytes)
 * </pre>
 *
 * Flag {@value #KEY_PROTECTED}: the stored key is the HMAC of the key,
 * so a reader without the keys shows it as bytes instead of trying to decode it.
 *
 * The associated data is the header (version and key id), the map name and the stored key: a
 * sealed value moved to another key or another map, or a header changed, fails to open. A random
 * 96-bit nonce per seal keeps one key safe for about 2<sup>32</sup> writes (NIST SP 800-38D):
 * rotate the current key well before that.
 *
 * <p><b>Protected key</b>: HMAC-SHA256 of the map name and the key bytes, 32 bytes. The same on
 * every JVM, so placement and equality work on it; the plain key travels inside the sealed value.
 * A key with an affinity is protected with its affinity: see {@link #protectKey}.
 */
final class MapCipher implements ValueCipherProvider.Codec {

    /**
     * Format version of a sealed value, its first byte. Also a type id the default serializer
     * reserves ({@code DefaultSerializer.SEALED}) and refuses with a clear error: a JVM that reads
     * an encrypted map as a plain one is told so.
     */
    static final byte VERSION = 62;

    /** Flag bit: the stored key of this value is a protected key (an HMAC), not the key itself. */
    static final int KEY_PROTECTED = 1;

    static final int NONCE_BYTES = 12;
    static final int TAG_BITS = 128;
    private static final String TRANSFORMATION = "AES/GCM/NoPadding";
    private static final String HMAC = "HmacSHA256";

    private final KeyProvider keys;
    private final ValueCipherProvider.Affinity affinity;
    private final Consumer<byte[]> nonces;

    /**
     * @param nonces fills an array with random bytes; must never repeat (a secure random, or the
     *               seeded random of a simulation)
     */
    MapCipher(KeyProvider keys, Consumer<byte[]> nonces, ValueCipherProvider.Affinity affinity) {
        this.affinity = Objects.requireNonNull(affinity);
        this.keys = Objects.requireNonNull(keys, "keys");
        this.nonces = Objects.requireNonNull(nonces, "nonces");
    }

    @Override
    public ValueCipherProvider.Entries entries(String map, boolean protectKeys) {
        return new EncryptedEntries(this, map, protectKeys);
    }

    /**
     * Checks that the provider gives a current key and an HMAC key of the right lengths, so that a
     * wrong setup fails when the node starts rather than on the first write.
     *
     * @throws LegioException naming what is wrong, never a key
     */
    @Override
    public void check() {
        String id = keys.currentKeyId();
        header(id, false);
        SecretKey current = keys.key(id);
        if (current == null) {
            throw new LegioException("The key provider has no key for its current id '" + id + "'");
        }
        requireLength(current, "Key '" + id + "'", true);
        requireLength(keys.hmacKey(), "The HMAC key", false);
    }

    /**
     * The key stored for {@code key} in {@code map}: HMAC-SHA256(map name, key), 32 bytes. A key
     * with an affinity keeps one: the HMAC is framed with a placement hash
     * that is itself an HMAC of the plain one, the same in every map. Keys with equal affinities thus
     * stay together, and the members never see the plain affinity, nor its hash.
     */
    @Override
    public byte[] protectKey(String map, byte[] key) {
        try {
            Mac mac = Mac.getInstance(HMAC);
            mac.init(keys.hmacKey());
            byte[] name = map.getBytes(StandardCharsets.UTF_8);
            mac.update(ByteBuffer.allocate(4).putInt(name.length).array());
            mac.update(name);
            mac.update(key);
            byte[] protectedKey = mac.doFinal();
            Integer hash = affinity.hash(key);
            if (hash == null) {
                return protectedKey;
            }
            // A negative length never prefixes a map name: this input is never that of a key.
            mac.update(ByteBuffer.allocate(8).putInt(-1).putInt(hash).array());
            return affinity.frame(ByteBuffer.wrap(mac.doFinal()).getInt(), protectedKey);
        } catch (GeneralSecurityException e) {
            throw new LegioException("Cannot protect a key of map '" + map + "': " + e.getMessage(), e);
        }
    }

    /**
     * Seals {@code plain} with the current key, bound to {@code map} and {@code storedKey}.
     *
     * @param keyProtected whether {@code storedKey} is a {@link #protectKey protected key}; written
     *                     in the header, which the authentication covers
     */
    @Override
    public byte[] seal(String map, byte[] storedKey, byte[] plain, boolean keyProtected) {
        String id = keys.currentKeyId();
        SecretKey key = keys.key(id);
        if (key == null) {
            throw new LegioException("The key provider has no key for its current id '" + id + "'");
        }
        byte[] header = header(id, keyProtected);
        byte[] nonce = new byte[NONCE_BYTES];
        nonces.accept(nonce);
        try {
            Cipher cipher = Cipher.getInstance(TRANSFORMATION);
            cipher.init(Cipher.ENCRYPT_MODE, key, new GCMParameterSpec(TAG_BITS, nonce));
            associate(cipher, header, map, storedKey);
            byte[] sealed = new byte[header.length + NONCE_BYTES + cipher.getOutputSize(plain.length)];
            System.arraycopy(header, 0, sealed, 0, header.length);
            System.arraycopy(nonce, 0, sealed, header.length, NONCE_BYTES);
            cipher.doFinal(plain, 0, plain.length, sealed, header.length + NONCE_BYTES);
            return sealed;
        } catch (GeneralSecurityException e) {
            throw new LegioException("Cannot encrypt a value of map '" + map + "': " + e.getMessage(), e);
        }
    }

    /**
     * Opens a value sealed by {@link #seal} for the same map and stored key.
     *
     * @throws LegioException when the bytes are not a sealed value, their key id is unknown, or
     *                        they fail authentication (changed, moved from another key or map, or
     *                        sealed with another key under the same id)
     */
    @Override
    public byte[] open(String map, byte[] storedKey, byte[] sealed) {
        if (sealed.length < 3 || sealed[0] != VERSION) {
            throw new LegioException("An entry of map '" + map + "' is not encrypted, or by an unknown format"
                    + " (written by a JVM without encryption for this map?)");
        }
        int idLength = sealed[2] & 0xFF;
        int headerLength = 3 + idLength;
        if (idLength == 0 || sealed.length < headerLength + NONCE_BYTES + TAG_BITS / 8) {
            throw new LegioException("An encrypted entry of map '" + map + "' is truncated");
        }
        String id = new String(sealed, 3, idLength, StandardCharsets.US_ASCII);
        SecretKey key = keys.key(id);
        if (key == null) {
            throw new LegioException(
                    "An entry of map '" + map + "' is encrypted with key '" + id + "', unknown to the key provider");
        }
        try {
            Cipher cipher = Cipher.getInstance(TRANSFORMATION);
            cipher.init(Cipher.DECRYPT_MODE, key, new GCMParameterSpec(TAG_BITS, sealed, headerLength, NONCE_BYTES));
            byte[] header = new byte[headerLength];
            System.arraycopy(sealed, 0, header, 0, headerLength);
            associate(cipher, header, map, storedKey);
            int offset = headerLength + NONCE_BYTES;
            return cipher.doFinal(sealed, offset, sealed.length - offset);
        } catch (AEADBadTagException e) {
            throw new LegioException("An entry of map '" + map + "' fails authentication: changed, moved from"
                    + " another key or map, or encrypted with another key named '" + id + "'");
        } catch (GeneralSecurityException e) {
            throw new LegioException("Cannot decrypt an entry of map '" + map + "': " + e.getMessage(), e);
        }
    }

    private static void associate(Cipher cipher, byte[] header, String map, byte[] storedKey) {
        byte[] name = map.getBytes(StandardCharsets.UTF_8);
        cipher.updateAAD(header);
        cipher.updateAAD(ByteBuffer.allocate(4).putInt(name.length).array());
        cipher.updateAAD(name);
        cipher.updateAAD(storedKey);
    }

    /** Version, flags and key id: the start of a sealed value. */
    private static byte[] header(String id, boolean keyProtected) {
        byte[] ascii = id == null ? new byte[0] : id.getBytes(StandardCharsets.US_ASCII);
        if (ascii.length == 0 || ascii.length > 255 || !id.chars().allMatch(c -> c > 0x20 && c < 0x7F)) {
            throw new LegioException("Invalid current key id '" + id + "': 1 to 255 printable ASCII characters");
        }
        byte[] header = new byte[3 + ascii.length];
        header[0] = VERSION;
        header[1] = (byte) (keyProtected ? KEY_PROTECTED : 0);
        header[2] = (byte) ascii.length;
        System.arraycopy(ascii, 0, header, 3, ascii.length);
        return header;
    }

    private static void requireLength(SecretKey key, String what, boolean exact) {
        byte[] encoded = key == null ? null : key.getEncoded();
        if (encoded == null) {
            throw new LegioException(what + " is missing or cannot be read");
        }
        int length = encoded.length;
        Arrays.fill(encoded, (byte) 0);
        if (exact ? length != KeyProvider.KEY_BYTES : length < KeyProvider.KEY_BYTES) {
            throw new LegioException(what + " has " + length + " bytes: " + (exact ? "exactly " : "at least ")
                    + KeyProvider.KEY_BYTES + " needed");
        }
    }
}

package io.fginc.legio.internal.crypto;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.fginc.legio.api.LegioException;
import io.fginc.legio.internal.serial.AffinityFrame;
import io.fginc.legio.internal.serial.DefaultSerializer;
import io.fginc.legio.spi.KeyProvider;
import io.fginc.legio.spi.ValueCipherProvider.Codec;
import java.nio.charset.StandardCharsets;
import java.security.SecureRandom;
import java.util.Arrays;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import javax.crypto.SecretKey;
import javax.crypto.spec.SecretKeySpec;
import org.junit.jupiter.api.Test;

/** The sealed value format: round trip, tamper detection, binding to map and key, rotation. */
class MapCipherTest {

    private static final SecureRandom RANDOM = new SecureRandom();
    private static final byte[] K1 = random(32);
    private static final byte[] K2 = random(32);
    private static final byte[] HMAC = random(32);

    private final Codec cipher = MapCipher.create(keys("k1", K1), RANDOM::nextBytes);
    private final byte[] storedKey = cipher.protectKey("orders", utf8("A-42"));
    private final byte[] plain = utf8("a value worth hiding");

    @Test
    void aSealedValueOpensToItsPlainTextAndShowsNoneOfIt() {
        byte[] sealed = cipher.seal("orders", storedKey, plain, false);

        assertArrayEquals(plain, cipher.open("orders", storedKey, sealed));
        // version, flags, id length, "k1", nonce, ciphertext of the same length, 16-byte tag
        assertEquals(1 + 1 + 1 + 2 + 12 + plain.length + 16, sealed.length);
        assertEquals(DefaultSerializer.SEALED, sealed[0]);
        assertFalse(contains(sealed, plain));
        assertFalse(contains(sealed, utf8("worth")));
        assertArrayEquals(
                new byte[0], cipher.open("orders", storedKey, cipher.seal("orders", storedKey, new byte[0], false)));
    }

    @Test
    void aJvmReadingASealedValueAsAPlainOneIsToldItIsEncrypted() {
        assertEquals(62, DefaultSerializer.SEALED);
        byte[] sealed = cipher.seal("orders", storedKey, plain, false);
        LegioException e = assertThrows(
                LegioException.class, () -> new DefaultSerializer(List.of(), Map.of(), true).fromBytes(sealed));
        assertTrue(e.getMessage().startsWith("The stored value is encrypted"), e.getMessage());
    }

    @Test
    void sealingTheSameValueTwiceGivesDifferentBytes() {
        Set<String> seen = new HashSet<>();
        for (int i = 0; i < 1000; i++) {
            assertTrue(seen.add(Arrays.toString(cipher.seal("orders", storedKey, plain, false))));
        }
    }

    @Test
    void anyChangedByteFailsAuthentication() {
        byte[] sealed = cipher.seal("orders", storedKey, plain, false);
        // the header is checked by its own messages: only nonce, ciphertext and tag here
        for (int i = 5; i < sealed.length; i++) {
            byte[] tampered = sealed.clone();
            tampered[i] ^= 0x01;
            LegioException e = assertThrows(LegioException.class, () -> cipher.open("orders", storedKey, tampered));
            assertTrue(e.getMessage().contains("fails authentication"), e.getMessage());
        }
        byte[] truncated = Arrays.copyOf(sealed, sealed.length - 1);
        assertThrows(LegioException.class, () -> cipher.open("orders", storedKey, truncated));
        assertThrows(LegioException.class, () -> cipher.open("orders", storedKey, Arrays.copyOf(sealed, 10)));
    }

    @Test
    void aChangedHeaderIsRefused() {
        byte[] sealed = cipher.seal("orders", storedKey, plain, false);
        byte[] version = sealed.clone();
        version[0] = 2;
        assertTrue(assertThrows(LegioException.class, () -> cipher.open("orders", storedKey, version))
                .getMessage()
                .contains("not encrypted"));
        byte[] id = sealed.clone();
        id[4] = '2'; // "k1" -> "k2", a key the provider does not have
        assertTrue(assertThrows(LegioException.class, () -> cipher.open("orders", storedKey, id))
                .getMessage()
                .contains("key 'k2', unknown"));
        byte[] flags = cipher.seal("orders", storedKey, plain, true);
        flags[1] = 0; // claims the key is in clear: the header is authenticated
        assertTrue(assertThrows(LegioException.class, () -> cipher.open("orders", storedKey, flags))
                .getMessage()
                .contains("fails authentication"));
    }

    @Test
    void theHeaderSaysWhetherTheStoredKeyIsAnHmac() {
        assertTrue(DefaultSerializer.sealedWithProtectedKey(cipher.seal("orders", storedKey, plain, true)));
        assertFalse(DefaultSerializer.sealedWithProtectedKey(cipher.seal("orders", storedKey, plain, false)));
        assertFalse(DefaultSerializer.sealedWithProtectedKey(utf8("plain value")));
        assertFalse(DefaultSerializer.sealedWithProtectedKey(new byte[0]));
    }

    @Test
    void aValueMovedToAnotherKeyOrMapFailsToOpen() {
        byte[] sealed = cipher.seal("orders", storedKey, plain, false);
        byte[] otherKey = cipher.protectKey("orders", utf8("A-43"));

        assertThrows(LegioException.class, () -> cipher.open("orders", otherKey, sealed));
        assertThrows(LegioException.class, () -> cipher.open("invoices", storedKey, sealed));
        // map name and key are length-prefixed: no shifting bytes between them
        byte[] shifted = cipher.seal("ab", utf8("c"), plain, false);
        assertThrows(LegioException.class, () -> cipher.open("a", utf8("bc"), shifted));
    }

    @Test
    void protectedKeysAreDeterministicPerMapAndKeyAndDependOnTheHmacKey() {
        assertEquals(32, storedKey.length);
        assertArrayEquals(storedKey, cipher.protectKey("orders", utf8("A-42")));
        assertFalse(Arrays.equals(storedKey, cipher.protectKey("invoices", utf8("A-42"))));
        assertFalse(Arrays.equals(storedKey, cipher.protectKey("orders", utf8("A-43"))));
        // "ab" + "c" and "a" + "bc" differ
        assertFalse(Arrays.equals(cipher.protectKey("ab", utf8("c")), cipher.protectKey("a", utf8("bc"))));
        KeyProvider otherHmac = KeyProvider.builder()
                .key("k1", K1)
                .current("k1")
                .hmacKey(random(32))
                .build();
        assertFalse(Arrays.equals(
                storedKey, MapCipher.create(otherHmac, RANDOM::nextBytes).protectKey("orders", utf8("A-42"))));
    }

    @Test
    void afterARotationNewValuesUseTheNewKeyAndOldOnesStillOpen() {
        byte[] old = cipher.seal("orders", storedKey, plain, false);
        KeyProvider rotated = KeyProvider.builder()
                .key("k1", K1)
                .key("k2", K2)
                .current("k2")
                .hmacKey(HMAC)
                .build();
        Codec after = MapCipher.create(rotated, RANDOM::nextBytes);
        byte[] fresh = after.seal("orders", storedKey, plain, false);

        assertEquals('2', fresh[4]);
        assertArrayEquals(plain, after.open("orders", storedKey, old));
        assertArrayEquals(plain, after.open("orders", storedKey, fresh));
        // the HMAC key is not rotated: stored keys stay the same
        assertArrayEquals(storedKey, after.protectKey("orders", utf8("A-42")));
        // a JVM without the new key cannot read the new values, and says which key it misses
        assertTrue(assertThrows(LegioException.class, () -> cipher.open("orders", storedKey, fresh))
                .getMessage()
                .contains("'k2'"));
    }

    @Test
    void anotherKeyUnderTheSameIdFailsAuthentication() {
        byte[] sealed = cipher.seal("orders", storedKey, plain, false);
        Codec impostor = MapCipher.create(keys("k1", K2), RANDOM::nextBytes);
        assertTrue(assertThrows(LegioException.class, () -> impostor.open("orders", storedKey, sealed))
                .getMessage()
                .contains("fails authentication"));
    }

    @Test
    void checkRefusesAProviderWithoutUsableKeys() {
        cipher.check();
        KeyProvider noCurrent = new KeyProvider() {
            @Override
            public String currentKeyId() {
                return "k9";
            }

            @Override
            public SecretKey key(String id) {
                return null;
            }

            @Override
            public SecretKey hmacKey() {
                return new SecretKeySpec(HMAC, "HmacSHA256");
            }
        };
        LegioException e = assertThrows(
                LegioException.class,
                () -> MapCipher.create(noCurrent, RANDOM::nextBytes).check());
        assertTrue(e.getMessage().contains("'k9'"), e.getMessage());
        LegioException seal = assertThrows(
                LegioException.class,
                () -> MapCipher.create(noCurrent, RANDOM::nextBytes).seal("m", storedKey, plain, false));
        assertTrue(seal.getMessage().contains("'k9'"), seal.getMessage());
    }

    @Test
    void aKeyWithAnAffinityKeepsOneTheSameInEveryMapButNotThePlainOne() {
        int plainHash = 0x0C07;
        byte[] order = AffinityFrame.frame(plainHash, utf8("O-1"));
        byte[] invoice = AffinityFrame.frame(plainHash, utf8("I-1"));

        byte[] storedOrder = cipher.protectKey("orders", order);
        byte[] storedInvoice = cipher.protectKey("invoices", invoice);
        assertTrue(AffinityFrame.isFramed(storedOrder));
        assertEquals(AffinityFrame.HEADER_BYTES + 32, storedOrder.length);
        assertEquals(AffinityFrame.placementHash(storedOrder), AffinityFrame.placementHash(storedInvoice));
        assertTrue(plainHash != AffinityFrame.placementHash(storedOrder), "the plain hash never reaches the members");
        assertArrayEquals(
                cipher.protectKey("orders", order), storedOrder, "deterministic, so equality and placement hold");
        assertFalse(contains(storedOrder, utf8("O-1")));

        Codec otherHmac = MapCipher.create(
                KeyProvider.builder()
                        .key("k1", K1)
                        .current("k1")
                        .hmacKey(random(32))
                        .build(),
                RANDOM::nextBytes);
        assertTrue(
                AffinityFrame.placementHash(otherHmac.protectKey("orders", order))
                        != AffinityFrame.placementHash(storedOrder),
                "derived from the HMAC key");
        assertFalse(AffinityFrame.isFramed(cipher.protectKey("orders", utf8("O-1"))), "no affinity, a bare HMAC");
        assertEquals(32, cipher.protectKey("orders", utf8("O-1")).length);
    }

    static KeyProvider keys(String id, byte[] key) {
        return KeyProvider.builder().key(id, key).current(id).hmacKey(HMAC).build();
    }

    static byte[] random(int n) {
        byte[] bytes = new byte[n];
        RANDOM.nextBytes(bytes);
        return bytes;
    }

    static byte[] utf8(String s) {
        return s.getBytes(StandardCharsets.UTF_8);
    }

    /** Whether {@code needle} appears anywhere in {@code haystack}. */
    static boolean contains(byte[] haystack, byte[] needle) {
        outer:
        for (int i = 0; i + needle.length <= haystack.length; i++) {
            for (int j = 0; j < needle.length; j++) {
                if (haystack[i + j] != needle[j]) {
                    continue outer;
                }
            }
            return true;
        }
        return false;
    }
}

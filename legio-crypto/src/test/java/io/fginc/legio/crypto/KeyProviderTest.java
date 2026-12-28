package io.fginc.legio.crypto;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.fginc.legio.spi.KeyProvider;
import java.io.OutputStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.KeyStore;
import java.security.SecureRandom;
import java.util.Base64;
import java.util.HashMap;
import java.util.Map;
import javax.crypto.spec.SecretKeySpec;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/** The built-in key sources: environment, PKCS12 keystore, builder; their checks and messages. */
class KeyProviderTest {

    private static final SecureRandom RANDOM = new SecureRandom();
    private final byte[] k1 = random(32);
    private final byte[] k2 = random(32);
    private final byte[] hmac = random(48);

    @TempDir
    Path tmp;

    @Test
    void theEnvironmentGivesEveryKeyWithLowerCasedIds() {
        KeyProvider keys = KeyProvider.fromEnvironment(env());

        assertEquals("k2026b", keys.currentKeyId());
        assertArrayEquals(k1, keys.key("k2026a").getEncoded());
        assertArrayEquals(k2, keys.key("k2026b").getEncoded());
        assertEquals("AES", keys.key("k2026a").getAlgorithm());
        assertArrayEquals(hmac, keys.hmacKey().getEncoded());
        assertNull(keys.key("current"), "LEGIO_KEY_CURRENT names the current key, it is not one");
        assertNull(keys.key("K2026A"));
    }

    @Test
    void environmentErrorsNameTheVariableAndNeverTheValue() {
        Map<String, String> noCurrent = env();
        noCurrent.remove("LEGIO_KEY_CURRENT");
        assertMessage(noCurrent, "LEGIO_KEY_CURRENT is not set");

        Map<String, String> noHmac = env();
        noHmac.remove("LEGIO_HMAC_KEY");
        assertMessage(noHmac, "LEGIO_HMAC_KEY is not set");

        Map<String, String> unknownCurrent = env();
        unknownCurrent.put("LEGIO_KEY_CURRENT", "K9");
        assertMessage(unknownCurrent, "current key 'k9' is missing");

        Map<String, String> notBase64 = env();
        notBase64.put("LEGIO_KEY_K2026A", "secret*value");
        String message = assertMessage(notBase64, "LEGIO_KEY_K2026A is not valid base64");
        assertFalse(message.contains("secret*value"));

        Map<String, String> shortKey = env();
        shortKey.put("LEGIO_KEY_K2026A", Base64.getEncoder().encodeToString(random(16)));
        assertMessage(
                shortKey, "Key 'k2026a' of the environment (LEGIO_KEY_<id>) has 16 bytes: AES-256 needs exactly 32");

        Map<String, String> shortHmac = env();
        shortHmac.put("LEGIO_HMAC_KEY", Base64.getEncoder().encodeToString(random(31)));
        assertMessage(shortHmac, "has 31 bytes: at least 32 needed");

        Map<String, String> badId = env();
        badId.put("LEGIO_KEY_K/1", Base64.getEncoder().encodeToString(k1));
        assertMessage(badId, "A key id is 1 to 64 letters");
    }

    @Test
    void aKeystoreGivesItsSecretKeysByAliasAndTheHmacEntry() throws Exception {
        char[] password = "changeit".toCharArray();
        Path file = keystore(password, Map.of("k1", k1, "k2", k2, "hmac", hmac));

        KeyProvider keys = KeyProvider.fromKeyStore(file, password, "K2");
        assertEquals("k2", keys.currentKeyId());
        assertArrayEquals(k1, keys.key("k1").getEncoded());
        assertArrayEquals(k2, keys.key("k2").getEncoded());
        assertArrayEquals(hmac, keys.hmacKey().getEncoded());
        assertNull(keys.key("hmac"));

        IllegalArgumentException wrongPassword = assertThrows(
                IllegalArgumentException.class, () -> KeyProvider.fromKeyStore(file, "nope".toCharArray(), "k1"));
        assertTrue(
                wrongPassword.getMessage().startsWith("Cannot read the keystore " + file), wrongPassword.getMessage());
        assertTrue(assertThrows(IllegalArgumentException.class, () -> KeyProvider.fromKeyStore(file, password, "k3"))
                .getMessage()
                .contains("current key 'k3' is missing from the keystore"));
        Path noHmac = keystore(password, Map.of("k1", k1));
        assertTrue(assertThrows(IllegalArgumentException.class, () -> KeyProvider.fromKeyStore(noHmac, password, "k1"))
                .getMessage()
                .startsWith("No HMAC key in the keystore"));
    }

    @Test
    void theBuilderChecksItsKeysAndCopiesThem() {
        byte[] key = k1.clone();
        KeyProvider keys =
                KeyProvider.builder().key("A", key).current("a").hmacKey(hmac).build();
        key[0] ^= 1;
        assertArrayEquals(k1, keys.key("a").getEncoded());
        assertFalse(keys.toString().contains(Base64.getEncoder().encodeToString(k1)));
        assertEquals("KeyProvider[current=a, ids=[a]]", keys.toString());

        assertThrows(
                IllegalArgumentException.class,
                () -> KeyProvider.builder().key("a", k1).hmacKey(hmac).build());
        assertThrows(
                IllegalArgumentException.class,
                () -> KeyProvider.builder().key("a", k1).current("a").build());
        assertThrows(
                IllegalArgumentException.class,
                () -> KeyProvider.builder()
                        .key("a", random(31))
                        .current("a")
                        .hmacKey(hmac)
                        .build());
        assertThrows(IllegalArgumentException.class, () -> KeyProvider.builder().key("", k1));
        assertThrows(IllegalArgumentException.class, () -> KeyProvider.builder().current("x".repeat(65)));
    }

    // --- helpers ------------------------------------------------------------------------------

    private Map<String, String> env() {
        Map<String, String> env = new HashMap<>();
        env.put("LEGIO_KEY_K2026A", Base64.getEncoder().encodeToString(k1));
        env.put("LEGIO_KEY_K2026B", Base64.getEncoder().encodeToString(k2));
        env.put("LEGIO_KEY_CURRENT", "K2026B");
        env.put("LEGIO_HMAC_KEY", Base64.getEncoder().encodeToString(hmac));
        env.put("PATH", "/usr/bin");
        return env;
    }

    private static String assertMessage(Map<String, String> env, String expected) {
        IllegalArgumentException e =
                assertThrows(IllegalArgumentException.class, () -> KeyProvider.fromEnvironment(env));
        assertTrue(e.getMessage().contains(expected), e.getMessage());
        return e.getMessage();
    }

    /** A PKCS12 file with these secret keys, each protected by the store's password, as keytool does. */
    private Path keystore(char[] password, Map<String, byte[]> entries) throws Exception {
        KeyStore store = KeyStore.getInstance("PKCS12");
        store.load(null, password);
        for (Map.Entry<String, byte[]> e : entries.entrySet()) {
            store.setEntry(
                    e.getKey(),
                    new KeyStore.SecretKeyEntry(new SecretKeySpec(e.getValue(), "AES")),
                    new KeyStore.PasswordProtection(password));
        }
        Path file = Files.createTempFile(tmp, "keys", ".p12");
        try (OutputStream out = Files.newOutputStream(file)) {
            store.store(out, password);
        }
        return file;
    }

    private static byte[] random(int n) {
        byte[] bytes = new byte[n];
        RANDOM.nextBytes(bytes);
        return bytes;
    }
}

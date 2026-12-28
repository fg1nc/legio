package io.fginc.legio.crypto;

import io.fginc.legio.spi.KeyProvider;
import java.io.IOException;
import java.io.InputStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.GeneralSecurityException;
import java.security.Key;
import java.security.KeyStore;
import java.util.Base64;
import java.util.Collections;
import java.util.Enumeration;
import java.util.LinkedHashMap;
import java.util.Locale;
import java.util.Map;
import java.util.regex.Pattern;
import javax.crypto.SecretKey;
import javax.crypto.spec.SecretKeySpec;

/** The built-in {@link KeyProvider}: a fixed set of keys held in memory, checked once. */
final class Keys implements KeyProvider {

    private static final Pattern ID = Pattern.compile("[A-Za-z0-9._-]{1,64}");
    private static final String ENV_PREFIX = "LEGIO_KEY_";
    private static final String ENV_CURRENT = "LEGIO_KEY_CURRENT";
    private static final String ENV_HMAC = "LEGIO_HMAC_KEY";
    private static final String KEYSTORE_HMAC_ALIAS = "hmac";

    private final Map<String, SecretKey> keys;
    private final String current;
    private final SecretKey hmac;

    private Keys(Map<String, SecretKey> keys, String current, SecretKey hmac) {
        this.keys = keys;
        this.current = current;
        this.hmac = hmac;
    }

    @Override
    public String currentKeyId() {
        return current;
    }

    @Override
    public SecretKey key(String id) {
        return keys.get(id);
    }

    @Override
    public SecretKey hmacKey() {
        return hmac;
    }

    /** Lists the ids only: a key provider's text must never show a key. */
    @Override
    public String toString() {
        return "KeyProvider[current=" + current + ", ids=" + keys.keySet() + "]";
    }

    /** A valid key id, lower-cased. */
    static String id(String id) {
        if (id == null || !ID.matcher(id).matches()) {
            throw new IllegalArgumentException(
                    "A key id is 1 to 64 letters, digits, '.', '_' or '-': " + (id == null ? "null" : "'" + id + "'"));
        }
        return id.toLowerCase(Locale.ROOT);
    }

    /**
     * Checks and copies the keys.
     *
     * @param source named in errors, for instance "the environment"
     */
    static Keys of(Map<String, byte[]> raw, String current, byte[] hmac, String source) {
        if (current == null) {
            throw new IllegalArgumentException("No current key id in " + source);
        }
        if (!raw.containsKey(current)) {
            throw new IllegalArgumentException("The current key '" + current + "' is missing from " + source);
        }
        if (hmac == null) {
            throw new IllegalArgumentException("No HMAC key in " + source);
        }
        if (hmac.length < KEY_BYTES) {
            throw new IllegalArgumentException(
                    "The HMAC key of " + source + " has " + hmac.length + " bytes: at least " + KEY_BYTES + " needed");
        }
        Map<String, SecretKey> keys = new LinkedHashMap<>();
        raw.forEach((id, bytes) -> {
            if (bytes.length != KEY_BYTES) {
                throw new IllegalArgumentException("Key '" + id + "' of " + source + " has " + bytes.length
                        + " bytes: AES-256 needs exactly " + KEY_BYTES);
            }
            keys.put(id, new SecretKeySpec(bytes, "AES"));
        });
        return new Keys(Collections.unmodifiableMap(keys), current, new SecretKeySpec(hmac, "HmacSHA256"));
    }

    static Keys fromEnvironment(Map<String, String> env) {
        Map<String, byte[]> keys = new LinkedHashMap<>();
        for (Map.Entry<String, String> e : env.entrySet()) {
            String name = e.getKey();
            if (name.startsWith(ENV_PREFIX) && !name.equals(ENV_CURRENT)) {
                keys.put(id(name.substring(ENV_PREFIX.length())), base64(name, e.getValue()));
            }
        }
        String current = env.get(ENV_CURRENT);
        if (current == null || current.isBlank()) {
            throw new IllegalArgumentException(ENV_CURRENT + " is not set: it names the key for new writes");
        }
        String hmac = env.get(ENV_HMAC);
        if (hmac == null || hmac.isBlank()) {
            throw new IllegalArgumentException(ENV_HMAC + " is not set: it protects the keys of encrypted maps");
        }
        return of(keys, id(current.trim()), base64(ENV_HMAC, hmac), "the environment (" + ENV_PREFIX + "<id>)");
    }

    static Keys fromKeyStore(Path path, char[] password, String currentKeyId) {
        KeyStore store;
        try (InputStream in = Files.newInputStream(path)) {
            store = KeyStore.getInstance("PKCS12");
            store.load(in, password);
        } catch (IOException | GeneralSecurityException e) {
            throw new IllegalArgumentException("Cannot read the keystore " + path + ": " + e.getMessage(), e);
        }
        Map<String, byte[]> keys = new LinkedHashMap<>();
        byte[] hmac = null;
        try {
            for (Enumeration<String> aliases = store.aliases(); aliases.hasMoreElements(); ) {
                String alias = aliases.nextElement();
                if (!store.isKeyEntry(alias)) {
                    continue;
                }
                Key key = store.getKey(alias, password);
                if (!(key instanceof SecretKey secret)) {
                    continue;
                }
                byte[] bytes = secret.getEncoded();
                if (alias.equalsIgnoreCase(KEYSTORE_HMAC_ALIAS)) {
                    hmac = bytes;
                } else {
                    keys.put(id(alias), bytes);
                }
            }
        } catch (GeneralSecurityException e) {
            throw new IllegalArgumentException("Cannot read the keys of " + path + ": " + e.getMessage(), e);
        }
        return of(keys, id(currentKeyId), hmac, "the keystore " + path);
    }

    private static byte[] base64(String variable, String value) {
        try {
            return Base64.getDecoder().decode(value.trim());
        } catch (IllegalArgumentException e) {
            throw new IllegalArgumentException(variable + " is not valid base64");
        }
    }
}

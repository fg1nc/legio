package io.fginc.legio.crypto;

import io.fginc.legio.spi.KeyProvider;
import io.fginc.legio.spi.KeyProvider.Builder;
import java.nio.file.Path;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Objects;

/// Key sources for encrypted maps and file trees. Each request owns its key material.
public final class KeySources implements KeyProvider.Sources {
    @Override
    public KeyProvider environment(Map<String, String> env) {
        return Keys.fromEnvironment(env);
    }

    @Override
    public KeyProvider keyStore(Path path, char[] password, String currentKeyId) {
        return Keys.fromKeyStore(path, password, currentKeyId);
    }

    @Override
    public Builder builder() {
        return new KeyBuilder();
    }

    private static final class KeyBuilder extends Builder {
        private final Map<String, byte[]> keys = new LinkedHashMap<>();
        private String current;
        private byte[] hmac;

        @Override
        public Builder key(String id, byte[] key) {
            keys.put(Keys.id(id), Objects.requireNonNull(key, "key").clone());
            return this;
        }

        @Override
        public Builder current(String id) {
            current = Keys.id(id);
            return this;
        }

        @Override
        public Builder hmacKey(byte[] key) {
            hmac = Objects.requireNonNull(key, "key").clone();
            return this;
        }

        @Override
        public KeyProvider build() {
            return Keys.of(keys, current, hmac, "the builder");
        }
    }
}

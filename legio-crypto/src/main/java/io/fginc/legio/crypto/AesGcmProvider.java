package io.fginc.legio.crypto;

import io.fginc.legio.spi.KeyProvider;
import io.fginc.legio.spi.ValueCipherProvider;
import java.util.function.Consumer;

/// Application-side encryption of maps and file trees.
public final class AesGcmProvider implements ValueCipherProvider {
    @Override
    public Codec create(KeyProvider keys, Consumer<byte[]> nonces, Affinity affinity) {
        return new MapCipher(keys, nonces, affinity);
    }
}

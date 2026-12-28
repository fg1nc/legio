package io.fginc.legio.internal.crypto;

import io.fginc.legio.api.LegioException;
import io.fginc.legio.internal.serial.AffinityFrame;
import io.fginc.legio.spi.KeyProvider;
import io.fginc.legio.spi.ValueCipherProvider;
import java.util.function.Consumer;

/// Adapts the member's key framing to the application encryption provider.
public final class MapCipher {
    private MapCipher() {}

    public static ValueCipherProvider.Codec create(KeyProvider keys, Consumer<byte[]> nonces) {
        try {
            return ValueCipherProvider.load().create(keys, nonces, new ValueCipherProvider.Affinity() {
                @Override
                public Integer hash(byte[] key) {
                    return AffinityFrame.isFramed(key) ? AffinityFrame.placementHash(key) : null;
                }

                @Override
                public byte[] frame(int hash, byte[] key) {
                    return AffinityFrame.frame(hash, key);
                }
            });
        } catch (IllegalStateException e) {
            throw new LegioException(e.getMessage(), e);
        }
    }
}

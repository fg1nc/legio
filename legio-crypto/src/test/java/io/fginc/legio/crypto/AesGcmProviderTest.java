package io.fginc.legio.crypto;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;

import io.fginc.legio.spi.KeyProvider;
import io.fginc.legio.spi.ValueCipherProvider;
import java.util.HexFormat;
import org.junit.jupiter.api.Test;

class AesGcmProviderTest {
    @Test
    void opensAStoredValueWithoutRewritingIt() {
        var hex = HexFormat.of();
        // Produced by the in-core implementation for an unframed key and fixture-only keys.
        byte[] key = hex.parseHex("6a05ae9b10418ceb5d2f5b180ecd9713ac6b0269fc1e9fb03c52d7f31c04532e");
        byte[] value = hex.parseHex("3e0104746573740101010101010101010101017644005e2384d333f4901aa0b6f6e85d83c3");
        var keys = KeyProvider.builder()
                .current("test")
                .key("test", new byte[32])
                .hmacKey(new byte[32])
                .build();
        var codec = ValueCipherProvider.load()
                .create(
                        keys,
                        unused -> {
                            throw new AssertionError();
                        },
                        new ValueCipherProvider.Affinity() {
                            @Override
                            public Integer hash(byte[] bytes) {
                                return null;
                            }

                            @Override
                            public byte[] frame(int hash, byte[] bytes) {
                                throw new AssertionError();
                            }
                        });
        codec.check();
        assertArrayEquals(key, codec.protectKey("m", new byte[] {1, 2}));
        assertArrayEquals(new byte[] {3, 4}, codec.open("m", key, value));
    }
}

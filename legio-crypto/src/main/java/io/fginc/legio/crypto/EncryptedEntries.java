package io.fginc.legio.crypto;

import io.fginc.legio.api.LegioException;
import io.fginc.legio.spi.ValueCipherProvider;
import io.fginc.legio.spi.ValueCipherProvider.Binding;
import io.fginc.legio.spi.ValueCipherProvider.Change;
import java.util.Arrays;
import java.util.Map;

/// With protected keys, the sealed payload contains [key length (varint) | key | value].
record EncryptedEntries(MapCipher cipher, String map, boolean protectsKeys) implements ValueCipherProvider.Entries {
    @Override
    public Binding bind(byte[] key) {
        byte[] stored = protectsKeys ? cipher.protectKey(map, key) : key;
        return new Binding() {
            @Override
            public byte[] storedKey() {
                return stored;
            }

            @Override
            public byte[] seal(byte[] value) {
                return cipher.seal(map, stored, protectsKeys ? withKey(key, value) : value, protectsKeys);
            }

            @Override
            public byte[] open(byte[] sealed) {
                byte[] plain = cipher.open(map, stored, sealed);
                return protectsKeys ? valueOf(map, plain) : plain;
            }
        };
    }

    @Override
    public Map.Entry<byte[], byte[]> open(byte[] storedKey, byte[] sealed) {
        byte[] plain = cipher.open(map, storedKey, sealed);
        return protectsKeys ? Map.entry(keyOf(map, plain), valueOf(map, plain)) : Map.entry(storedKey, plain);
    }

    @Override
    public Change change(byte[] storedKey, byte[] oldValue, byte[] newValue, boolean includeValues) {
        byte[] before = oldValue == null ? null : cipher.open(map, storedKey, oldValue);
        byte[] after = newValue == null ? null : cipher.open(map, storedKey, newValue);
        byte[] key = storedKey;
        if (protectsKeys) {
            byte[] any = after != null ? after : before;
            if (any == null) {
                throw new LegioException("An event of map '" + map + "' came without the value holding its key");
            }
            key = keyOf(map, any);
            before = before == null ? null : valueOf(map, before);
            after = after == null ? null : valueOf(map, after);
        }
        return new Change(key, includeValues ? before : null, includeValues ? after : null);
    }

    static byte[] withKey(byte[] key, byte[] value) {
        int lengthBytes = varintLength(key.length);
        byte[] plain = new byte[lengthBytes + key.length + value.length];
        int at = 0;
        for (int v = key.length; ; v >>>= 7) {
            if (v < 0x80) {
                plain[at++] = (byte) v;
                break;
            }
            plain[at++] = (byte) ((v & 0x7F) | 0x80);
        }
        System.arraycopy(key, 0, plain, at, key.length);
        System.arraycopy(value, 0, plain, at + key.length, value.length);
        return plain;
    }

    private static int varintLength(int v) {
        int n = 1;
        while (v >= 0x80) {
            v >>>= 7;
            n++;
        }
        return n;
    }

    /** {@code [offset of the key, key length]} in a plain text with its key. */
    private static int[] keySpan(String map, byte[] plain) {
        int length = 0;
        int at = 0;
        for (int shift = 0; ; shift += 7) {
            if (at >= plain.length || shift > 28) {
                throw new LegioException("An encrypted entry of map '" + map + "' has no valid key inside");
            }
            byte b = plain[at++];
            length |= (b & 0x7F) << shift;
            if (b >= 0) {
                break;
            }
        }
        if (length < 0 || length > plain.length - at) {
            throw new LegioException("An encrypted entry of map '" + map + "' has no valid key inside");
        }
        return new int[] {at, length};
    }

    static byte[] keyOf(String map, byte[] plain) {
        int[] span = keySpan(map, plain);
        return Arrays.copyOfRange(plain, span[0], span[0] + span[1]);
    }

    static byte[] valueOf(String map, byte[] plain) {
        int[] span = keySpan(map, plain);
        return Arrays.copyOfRange(plain, span[0] + span[1], plain.length);
    }
}

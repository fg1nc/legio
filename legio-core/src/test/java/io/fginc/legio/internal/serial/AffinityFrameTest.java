package io.fginc.legio.internal.serial;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.fginc.legio.api.LegioException;
import java.math.BigDecimal;
import java.time.Instant;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.UUID;
import org.junit.jupiter.api.Test;

/** The stored form of a key with an affinity: header, placement hash, recognition. */
class AffinityFrameTest {

    private final DefaultSerializer serializer = new DefaultSerializer(List.of(), Map.of(), true);

    @Test
    void aFramedKeyCarriesItsHashAndItsBytes() {
        byte[] key = serializer.toBytes("O-1");
        byte[] framed = AffinityFrame.frame(1234, key);

        assertEquals(AffinityFrame.HEADER_BYTES + key.length, framed.length);
        assertTrue(AffinityFrame.isFramed(framed));
        assertEquals(1234, AffinityFrame.placementHash(framed));
        assertArrayEquals(key, AffinityFrame.key(framed));
        assertEquals(
                -1, AffinityFrame.placementHash(AffinityFrame.frame(-1, new byte[0])), "an empty key, a negative hash");
    }

    @Test
    void framingWithTheHashOfAPlainKeyPlacesBothAlike() {
        byte[] customer = serializer.toBytes("C-7");
        byte[] order = AffinityFrame.frame(AffinityFrame.placementHash(customer), serializer.toBytes("O-1"));

        assertEquals(Arrays.hashCode(customer), AffinityFrame.placementHash(customer));
        assertEquals(AffinityFrame.placementHash(customer), AffinityFrame.placementHash(order));
    }

    @Test
    void aPlainKeyIsLeftAsItIs() {
        byte[] key = serializer.toBytes("C-7");
        assertFalse(AffinityFrame.isFramed(key));
        assertSame(key, AffinityFrame.key(key));
        byte[] almost = AffinityFrame.frame(5, key);
        almost[6] ^= 1; // the complement no longer matches
        assertFalse(AffinityFrame.isFramed(almost));
        assertFalse(AffinityFrame.isFramed(new byte[] {DefaultSerializer.AFFINITY, 0, 0, 0}), "too short");
    }

    @Test
    void theDefaultSerializerNeverWritesAFrameAndRefusesToReadOne() {
        for (Object value : List.of(
                "x",
                61,
                61L,
                -1,
                new byte[] {61},
                UUID.randomUUID(),
                Instant.EPOCH,
                BigDecimal.TEN,
                List.of(61),
                Map.of(61, 61))) {
            byte[] bytes = serializer.toBytes(value);
            assertFalse(AffinityFrame.isFramed(bytes), String.valueOf(value));
            assertTrue(bytes[0] != DefaultSerializer.AFFINITY, String.valueOf(value));
        }
        LegioException e = assertThrows(
                LegioException.class, () -> serializer.fromBytes(AffinityFrame.frame(1, serializer.toBytes("O-1"))));
        assertTrue(e.getMessage().contains("affinity"), e.getMessage());
    }

    @Test
    void randomBytesAreAlmostNeverTakenForAFrame() {
        Random random = new Random(57);
        int framed = 0;
        for (int i = 0; i < 200_000; i++) {
            byte[] hmac = new byte[32];
            random.nextBytes(hmac);
            hmac[0] = DefaultSerializer.AFFINITY; // worst case: the first byte already matches
            if (AffinityFrame.isFramed(hmac)) framed++;
        }
        assertEquals(0, framed);
    }
}

package io.fginc.legio.pem;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.fginc.legio.api.LegioException;
import io.fginc.legio.spi.PemProvider;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import org.junit.jupiter.api.Test;

class PemStoresTest {
    @Test
    void decoderUsesSnapshotWithoutOpeningPathsOrLeakingContents() {
        var decoder = PemProvider.load();
        byte[] damaged = "-----BEGIN CERTIFICATE-----\nconfidential".getBytes(StandardCharsets.US_ASCII);
        var failure = assertThrows(
                LegioException.class,
                () -> decoder.decode(
                        Path.of("member.crt"), damaged, Path.of("member.key"), new byte[0], null, damaged));
        assertTrue(failure.getMessage().contains("member.crt"));
        assertTrue(failure.getMessage().contains("cut short"));
        assertFalse(failure.getMessage().contains("confidential"));
        assertNull(failure.getCause());
    }
}

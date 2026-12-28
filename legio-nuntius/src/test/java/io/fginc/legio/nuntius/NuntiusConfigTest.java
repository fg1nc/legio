package io.fginc.legio.nuntius;

import static org.junit.jupiter.api.Assertions.*;

import java.util.Map;
import org.junit.jupiter.api.Test;

class NuntiusConfigTest {
    @Test
    void rejectsMissingOrMalformedSettingsBeforeConnecting() {
        assertThrows(IllegalArgumentException.class, () -> NuntiusConfig.connect(key -> null));
        for (String value :
                java.util.List.of("", "http://host,", "http://host,https://host", "http://user:pass@host")) {
            assertThrows(
                    IllegalArgumentException.class,
                    () -> NuntiusConfig.connect(Map.of(NuntiusConfig.SERVERS, value)::get));
        }
        var invalid = Map.of(NuntiusConfig.SERVERS, "https://host", NuntiusConfig.TOKEN, "secret\r\n");
        var error = assertThrows(IllegalArgumentException.class, () -> NuntiusConfig.connect(invalid::get));
        assertFalse(error.getMessage().contains("secret"));
    }
}

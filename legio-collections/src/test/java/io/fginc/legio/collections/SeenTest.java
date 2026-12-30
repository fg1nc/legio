package io.fginc.legio.collections;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.fginc.legio.spi.Versioned;
import java.nio.charset.StandardCharsets;
import java.util.Base64;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;

class SeenTest {
    private static final java.util.function.Predicate<String> NONE = process -> false;

    private static Versioned total(String process, long date) {
        return new Versioned(new byte[8], date, process);
    }

    @Test
    void aCopyHoldsWhatWasSeenOnceItHoldsAsRecentAChangeOfEachProcess() {
        var seen = Seen.of(List.of(total("a", 5), total("b", 8)));
        assertTrue(seen.heldBy(NONE, Map.of("a", total("a", 5), "b", total("b", 9), "c", total("c", 1))::get));
        assertFalse(seen.heldBy(NONE, Map.of("a", total("a", 4), "b", total("b", 9))::get));
        assertFalse(seen.heldBy(NONE, Map.of("b", total("b", 9))::get));
        assertTrue(Seen.parse("").heldBy(NONE, process -> null));
    }

    @Test
    void theTextKeepsEverythingAndFitsInARequest() {
        var seen = Seen.of(List.of(total("été/1", Long.MAX_VALUE), total("b", 1)));
        assertEquals(seen, Seen.parse(seen.text()));
        assertTrue(seen.text().matches("[A-Za-z0-9_-]+"), seen.text());
        assertEquals("", Seen.of(List.of()).text());
    }

    @Test
    void aTextOfAnotherOriginIsRefused() {
        String truncated = Seen.of(List.of(total("a", 5))).text().substring(4);
        String huge = Base64.getUrlEncoder().encodeToString(new byte[] {127, -1, -1, -1});
        String more = Base64.getUrlEncoder().encodeToString("\0\0\0\0more".getBytes(StandardCharsets.UTF_8));
        for (String text : List.of("12", "é", "a b", truncated, huge, more))
            assertThrows(IllegalArgumentException.class, () -> Seen.parse(text), text);
    }
}

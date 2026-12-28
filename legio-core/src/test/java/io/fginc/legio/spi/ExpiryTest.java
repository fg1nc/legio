package io.fginc.legio.spi;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.junit.jupiter.api.Test;

class ExpiryTest {

    @Test
    void timeToLiveIsAnAbsoluteInstant() {
        Expiry e = new Expiry(1_000, 0);
        assertFalse(e.expired(999, 0));
        assertTrue(e.expired(1_000, 999));
        assertTrue(e.ttlExpired(1_000));
    }

    @Test
    void maxIdleCountsFromTheLastAccess() {
        Expiry e = new Expiry(0, 100);
        assertFalse(e.expired(1_099, 1_000));
        assertTrue(e.expired(1_100, 1_000));
        assertFalse(e.ttlExpired(Long.MAX_VALUE));
    }

    @Test
    void noneNeverExpiresAndNegativeIsRefused() {
        assertTrue(Expiry.NONE.none());
        assertFalse(Expiry.NONE.expired(Long.MAX_VALUE, 0));
        assertThrows(IllegalArgumentException.class, () -> new Expiry(-1, 0));
    }

    @Test
    void anExpiredEntryBecomesTheRemovalMarkerOfItsVersion() {
        Versioned v = new Versioned(new byte[] {1}, (5_000L << 16) | 3, "w", new Expiry(6_000, 0));
        assertEquals(5_000, v.writeMillis());
        Versioned marker = v.asRemoved();
        assertNull(marker.value());
        assertEquals(Expiry.NONE, marker.expiry());
        assertFalse(marker.supersedes(v));
        assertFalse(v.supersedes(marker));
    }

    @Test
    void lruEvictsTheOldestAccessAndLfuTheFewestHits() {
        EntryAccess oldFrequent = new EntryAccess(10, 50);
        EntryAccess recentRare = new EntryAccess(20, 1);
        assertTrue(EvictionPolicy.LRU.compare(oldFrequent, recentRare) < 0);
        assertTrue(EvictionPolicy.LFU.compare(recentRare, oldFrequent) < 0);
        assertTrue(EvictionPolicy.LFU.compare(new EntryAccess(10, 1), recentRare) < 0);
    }
}

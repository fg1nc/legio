package io.fginc.legio.spi;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.junit.jupiter.api.Test;

class VersionedTest {

    private static final byte[] VALUE = {1};

    @Test
    void theLaterTimestampWinsWhateverTheWriter() {
        Versioned early = new Versioned(VALUE, 10, "z");
        Versioned late = new Versioned(null, 11, "a");
        assertTrue(late.supersedes(early));
        assertFalse(early.supersedes(late));
    }

    @Test
    void equalTimestampsAreDecidedByTheWriterTheSameWayOnEveryNode() {
        Versioned a = new Versioned(VALUE, 10, "a");
        Versioned b = new Versioned(null, 10, "b");
        assertTrue(b.supersedes(a));
        assertFalse(a.supersedes(b));
    }

    @Test
    void aVersionDoesNotSupersedeItself() {
        Versioned v = new Versioned(VALUE, 10, "a");
        assertFalse(v.supersedes(new Versioned(VALUE, 10, "a")));
    }
}

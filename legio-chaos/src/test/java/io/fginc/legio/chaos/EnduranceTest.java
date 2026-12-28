package io.fginc.legio.chaos;

import static org.junit.jupiter.api.Assertions.*;

import org.junit.jupiter.api.Test;

class EnduranceTest {
    @Test
    void automationCannotSelectAnotherComposeProject() {
        assertEquals("legio-chaos", Cluster.project(null));
        assertEquals("legio-ci-123-2", Cluster.project("legio-ci-123-2"));
        assertThrows(IllegalArgumentException.class, () -> Cluster.project("legio-chaos"));
        assertThrows(IllegalArgumentException.class, () -> Cluster.project("production"));
        assertThrows(IllegalArgumentException.class, () -> Cluster.project(""));
    }

    @Test
    void distinguishesMissingDifferentAndUnverifiedFromUnsuccessfulWrites() {
        var count = new Endurance.Count();
        assertFalse(count.ok());
        count.observe(new History.Event("a", "a", true, false));
        count.observe(new History.Event("b", "b", true, true));
        count.observe(new History.Event("b", "b", false, true));
        assertEquals(1, count.refused);
        assertEquals(1, count.acknowledged);
        assertTrue(count.ok());
        count.observe(new History.Event("c", null, false, false));
        assertFalse(count.ok());
        count.observe(new History.Event("d", null, false, true));
        count.observe(new History.Event("e", "f", false, true));
        assertEquals(1, count.unavailable);
        assertEquals(1, count.missing);
        assertEquals(1, count.different);
        assertEquals(3, count.reads);
    }
}

package io.fginc.legio.reports;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.fginc.legio.MapTraffic;
import io.fginc.legio.MapTraffic.Histogram;
import java.util.Map;
import org.junit.jupiter.api.Test;

class TrafficReportTest {
    private static final Histogram EMPTY = new Histogram(0, Map.of());

    @Test
    void staleMissingAndReplacedSourcesDoNotEnterTheClusterDistribution() {
        var fresh = new MapTraffic("a", 1, 9999, new Histogram(1, Map.of(30, 2L)), EMPTY, EMPTY, EMPTY);
        var other = new MapTraffic("b", 2, 9999, EMPTY, EMPTY, new Histogram(0, Map.of(5, 10L)), EMPTY);
        var stale = new MapTraffic("c", 1, 4999, EMPTY, new Histogram(9, Map.of(1, 111L)), EMPTY, EMPTY);
        var answers = Map.of("a", fresh, "b", other, "c", stale);
        var json = TrafficReport.json(Map.of("a", 1L, "b", 2L, "c", 1L, "d", 1L), answers, 10000);
        assertTrue(json.contains("\"expected\":4"), json);
        assertTrue(json.contains("\"covered\":2"), json);
        assertTrue(json.contains("\"status\":\"stale\""), json);
        assertTrue(json.contains("\"status\":\"missing\""), json);
        assertTrue(json.contains("\"all\":{\"read\":{\"count\":13,\"errors\":1"), json);
        assertFalse(json.contains("\"errors\":9"));
        var changed = TrafficReport.json(Map.of("a", 2L), answers, 10000);
        assertTrue(changed.contains("\"covered\":0,\"cluster\":null"), changed);
        var returning = TrafficReport.json(Map.of("b", 2L), answers, 10000);
        assertTrue(returning.contains("\"covered\":1"), returning);
        assertTrue(returning.contains("\"all\":{\"read\":{\"count\":10,\"errors\":0"), returning);
    }
}

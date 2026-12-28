package io.fginc.legio.examples.map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.fginc.legio.EntryEvent;
import io.fginc.legio.EventsLost;
import java.util.ArrayList;
import java.util.List;
import org.junit.jupiter.api.Test;

class EntryListenerDemoTest {
    @Test
    void primaryCallbacksAndLossesDoNotSatisfyTheWaitForRemoteEvents() {
        var trace = new EntryListenerDemo.EventTrace();
        List<EntryEvent<String, Integer>> received = new ArrayList<>();
        var remote = trace.listener("received", received);
        var added = new EntryEvent<>(EntryEvent.Type.ADDED, "stock", "pears", null, 4);
        remote.onEvent(added);
        trace.listener("primary", null).onEvent(new EntryEvent<>(EntryEvent.Type.EXPIRED, "stock", "pears", 4, null));
        remote.onLost(new EventsLost("stock", 17, 1));

        assertEquals(List.of(added), received);
        String report = trace.toString();
        assertTrue(report.contains("received EntryEvent[type=ADDED"), report);
        assertTrue(report.contains("primary EntryEvent[type=EXPIRED"), report);
        assertTrue(report.contains("received EventsLost[map=stock, partition=17, count=1]"), report);
    }
}

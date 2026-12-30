package io.fginc.legio.server;

import com.sun.net.httpserver.HttpExchange;
import io.fginc.legio.api.Compute;
import io.fginc.legio.api.LegioMap;
import io.fginc.legio.api.MapPredicate;
import io.fginc.legio.operations.ComputeWire;
import java.io.IOException;

/**
 * Operations on the entries of a map that match a predicate, for the operator: they may touch the whole
 * map, as {@code clear} does. A processor needs the operator token, as on {@code /portable/compute}. The
 * predicate and the processor are data, never code. The answer is the number of entries.
 */
record MatchingEntriesApi(LegioMap<String, String> map) {
    static boolean accepts(String action) {
        return action.equals("removeAllWhere") || action.equals("executeOnEntries");
    }

    void handle(HttpExchange ex, String action) throws IOException {
        boolean processes = action.equals("executeOnEntries");
        if (!MapAccess.operator(ex) || processes && ex.getPrincipal() == null) {
            Http.sendError(ex, 403, "Forbidden");
            return;
        }
        String body = MapBatchApi.read(ex);
        if (body == null) return;
        try {
            long entries;
            if (processes) {
                var fields = ComputeWire.read(body, 2);
                var predicate = new MapPredicate(present(fields.get(0)));
                Compute.Processor processor = ComputeWire.processor(present(fields.get(1)));
                if (processor.value() != null && !MapBatchApi.allowed(ex, processor.value())) return;
                entries = map.executeOnEntries(processor, predicate);
            } else {
                entries = map.removeAll(new MapPredicate(body));
            }
            Http.send(ex, 200, Long.toString(entries));
        } catch (ClassCastException e) {
            Http.sendError(ex, 409, "Some matching entries are not text: left unchanged, unlike the others");
        }
    }

    private static String present(String field) {
        if (field == null) throw new IllegalArgumentException();
        return field;
    }
}

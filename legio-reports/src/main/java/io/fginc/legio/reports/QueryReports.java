package io.fginc.legio.reports;

import io.fginc.legio.LegioNode;
import io.fginc.legio.operations.ComputeLines;
import java.io.IOException;
import java.util.List;

/** HTTP and embedded entry points for the shared query formatter. */
public final class QueryReports {
    private QueryReports() {}

    public static final int DEFAULT_LIMIT = ComputeLines.DEFAULT_LIMIT;
    public static final int MAX_LIMIT = ComputeLines.MAX_LIMIT;
    public static final int MAX_PAGE_CHARS = ComputeLines.MAX_PAGE_CHARS;

    public record Page(String body, String next) {}

    public static String join(List<String> bodies, boolean json) {
        return ComputeLines.join(bodies, json);
    }

    public static String query(
            LegioNode node,
            String map,
            String expression,
            String select,
            String aggregate,
            String group,
            boolean json) {
        try {
            return ComputeLines.query(node.compute(), map, expression, select, aggregate, group, json);
        } catch (InterruptedException stopped) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException(stopped);
        } catch (IOException failed) {
            throw new java.io.UncheckedIOException(failed);
        }
    }

    public static Page query(
            LegioNode node,
            String map,
            String expression,
            String select,
            String aggregate,
            String group,
            boolean json,
            String cursor,
            int limit) {
        try {
            var page =
                    ComputeLines.query(node.compute(), map, expression, select, aggregate, group, json, cursor, limit);
            return new Page(page.body(), page.next());
        } catch (InterruptedException stopped) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException(stopped);
        } catch (IOException failed) {
            throw new java.io.UncheckedIOException(failed);
        }
    }
}

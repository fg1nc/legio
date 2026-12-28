package io.fginc.legio.operations;

import io.fginc.legio.api.Compute;
import io.fginc.legio.api.Compute.Application;
import java.io.IOException;
import java.util.List;
import java.util.Optional;
import java.util.ServiceLoader;

/** Shared text and JSON rendering for command-line clients and server reports. */
public final class ComputeLines {
    private ComputeLines() {}

    public static String count(BatchOperations.Count job, boolean json) {
        return renderer().count(job, json);
    }

    /** Rows a page of {@link #query} holds by default. */
    public static final int DEFAULT_LIMIT = 1_000;

    /** Rows a page of {@link #query} holds at most. */
    public static final int MAX_LIMIT = 10_000;

    /** A page of rows ends once its text reaches this many characters, whatever the limit. */
    public static final int MAX_PAGE_CHARS = 16 << 20;

    /**
     * One page of a query's result.
     *
     * @param body the rows, as text or a JSON array; an aggregate's value
     * @param next where the next page starts, {@code null} after the last one
     */
    public record Page(String body, String next) {}

    public static String query(
            Compute compute, String map, String expression, String select, String aggregate, String group, boolean json)
            throws IOException, InterruptedException {
        return renderer().query(compute, map, expression, select, aggregate, group, json);
    }

    /** The bodies of successive pages as one: the rows of each, in order. */
    public static String join(List<String> bodies, boolean json) {
        return renderer().join(bodies, json);
    }

    /**
     * One page of a query: at most {@code limit} rows, and about {@value #MAX_PAGE_CHARS} characters at most
     * of them, from {@code cursor} ({@code null}: the first page). Only a page of entries is held at
     * a time, so a query of a whole map never needs its size in memory. A projection is a comma
     * separated list, an aggregate is count or function:path; an aggregate is a single page. Rows are
     * sorted within their page.
     *
     * @throws IllegalArgumentException when the query, the cursor or the limit is invalid
     */
    public static Page query(
            Compute compute,
            String map,
            String expression,
            String select,
            String aggregate,
            String group,
            boolean json,
            String cursor,
            int limit)
            throws IOException, InterruptedException {
        return renderer().query(compute, map, expression, select, aggregate, group, json, cursor, limit);
    }

    public static String jobs(Compute jobs, String action, List<String> args, boolean json)
            throws IOException, InterruptedException {
        return renderer().jobs(jobs, action, args, json);
    }

    public static String applications(List<Application> apps, boolean json) {
        return renderer().applications(apps, json);
    }

    public static String receipt(Compute.Receipt receipt, boolean json) {
        return renderer().receipt(receipt, json);
    }

    public static String frozenMap(DurableSubmissions.FrozenMap copy, boolean json) {
        return renderer().frozenMap(copy, json);
    }

    /** Provider of the command views. The launcher includes the legio-render module. */
    public interface Renderer {
        String count(BatchOperations.Count job, boolean json);

        String query(
                Compute compute,
                String map,
                String expression,
                String select,
                String aggregate,
                String group,
                boolean json)
                throws IOException, InterruptedException;

        String join(List<String> bodies, boolean json);

        Page query(
                Compute compute,
                String map,
                String expression,
                String select,
                String aggregate,
                String group,
                boolean json,
                String cursor,
                int limit)
                throws IOException, InterruptedException;

        String jobs(Compute jobs, String action, List<String> args, boolean json)
                throws IOException, InterruptedException;

        String applications(List<Application> apps, boolean json);

        String receipt(Compute.Receipt receipt, boolean json);

        String frozenMap(DurableSubmissions.FrozenMap copy, boolean json);
    }

    private static final Optional<Renderer> PROVIDER =
            ServiceLoader.load(Renderer.class, Renderer.class.getClassLoader()).findFirst();

    private static Renderer renderer() {
        return PROVIDER.orElseThrow(() -> new IllegalStateException(
                "Command output requires io.fginc.legio:legio-render on the class path or module path"));
    }
}

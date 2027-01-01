package io.fginc.legio.server.spi;

/**
 * A caller recognized by a {@link SignIn}, for one request. Every right is refused by default, and an
 * exception refuses the right that was asked.
 */
public interface Access {

    /**
     * Who acts, for the audit: the server adds the name of the extension, as in {@code ldap:alice}.
     * From 1 to 200 characters, without control characters.
     */
    String name();

    /**
     * Whether the caller administers the cluster, like the operator token: every right, on every map. Over JDBC,
     * only such a caller empties or drops a table, as it does for a map over HTTP.
     */
    default boolean operator() {
        return false;
    }

    /**
     * Whether the caller may read this map or structure, or also change it. Never asked for Legio's own maps.
     * Over JDBC, the same right opens the table of that name. To change a table is also to create it or add columns.
     */
    default boolean map(String map, boolean write) {
        return false;
    }

    /** Whether the caller may follow this batch, or also pause, resume and cancel it. */
    default boolean batch(String id, boolean control) {
        return false;
    }

    /**
     * Whether the caller may check, submit and follow the workflows described in files. Such a file reads and
     * writes everything the members open to workflows, whatever the other rights of the caller.
     */
    default boolean workflows() {
        return false;
    }

    /** Whether the caller may read the measures of each member, {@code GET /metrics}. Opens nothing else. */
    default boolean metrics() {
        return false;
    }

    /**
     * Whether the caller may only read the metrics. The server then refuses it every other route outside
     * {@code /health}, including those that any known caller may use, such as the list of its own maps
     * or a new identifier. By default, a caller that reads the metrics is confined to them: return
     * {@code false} for one that also has rights on maps, batches or workflows.
     */
    default boolean metricsOnly() {
        return metrics();
    }
}

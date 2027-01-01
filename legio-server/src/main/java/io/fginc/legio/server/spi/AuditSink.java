package io.fginc.legio.server.spi;

import java.util.List;

/**
 * Receives each subscribed HTTP or JDBC action once it is done and before it is answered, refusals included, besides
 * the server's own audit. An unknown caller is refused first, then recorded. Called on the thread of the
 * request, by several at once: the caller waits for this method, so limit how long it can take. An exception
 * is logged and changes nothing for the caller.
 */
@FunctionalInterface
public interface AuditSink {
    void record(AdminAction action);

    /**
     * The same, with the names of the SQL tables concerned. The server calls this method for every action, with an
     * empty list for all but the JDBC ones. By default the names are left out. Implement it to keep them, and
     * protect the audit accordingly.
     *
     * @param action  the action, which never holds a table name
     * @param targets the exact names of the tables, sorted. After a refusal, those that the cluster declares among
     *                the ones asked for
     */
    default void recordWithTargets(AdminAction action, List<String> targets) {
        record(action);
    }
}

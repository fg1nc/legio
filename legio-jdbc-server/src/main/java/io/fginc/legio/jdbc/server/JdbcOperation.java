package io.fginc.legio.jdbc.server;

import java.net.InetAddress;
import java.time.Instant;
import java.util.List;
import java.util.Optional;

/**
 * One operation of a JDBC caller, for an audit. It never holds SQL text, a value or an error message.
 *
 * @param start   when the request arrived
 * @param source  the other end of the connection: the proxy, when there is one
 * @param caller  the name of the caller, blank for anonymous local access, empty when nobody was recognized
 * @param kind    what was asked
 * @param tables  the tables concerned, sorted. After a failure, only those that the cluster declares: a name that it
 *                does not know stays out, since it could be anything the caller typed
 * @param outcome whether it was done
 * @param status  the HTTP status answered. Avatica answers 500 for every statement that fails, refused or not
 */
public record JdbcOperation(
        Instant start,
        InetAddress source,
        Optional<String> caller,
        Kind kind,
        List<String> tables,
        Outcome outcome,
        int status) {

    /** What a JDBC request does. */
    public enum Kind {
        /** Opens a connection, or presents credentials that nobody recognizes. */
        CONNECT,
        /** Lists tables, columns or keys. */
        METADATA,
        /** Runs a query. Its next pages are the same operation. */
        READ,
        /** Changes rows. A batch is one operation. */
        WRITE,
        /** Creates a table. */
        CREATE,
        /** Changes the columns of a table. */
        ALTER,
        /** Removes a table and its rows. */
        DROP,
        /** Removes the rows of a table. */
        TRUNCATE,
        /** Anything else, refused before its purpose is known. */
        UNKNOWN
    }

    /** How an operation ended. */
    public enum Outcome {
        /** Done. For a query, its first page is ready. */
        ACCEPTED,
        /** Nothing was done: missing right, invalid statement or parameter, conflict, limit. */
        REFUSED,
        /** Failed on the way. Some or all of the changes may have been made. */
        ERROR
    }
}

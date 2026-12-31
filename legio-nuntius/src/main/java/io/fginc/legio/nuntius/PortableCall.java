package io.fginc.legio.nuntius;

import io.fginc.legio.api.LegioException;
import io.fginc.legio.api.UnknownOutcomeException;
import io.fginc.legio.api.protocol.ServiceWire;
import java.io.IOException;
import java.util.function.Function;

/**
 * The operations of one named CP object reached through a server, each sent once: the server retries it
 * inside the cluster, and a lost HTTP answer leaves the outcome of a change unknown.
 *
 * @param route      what comes before the operation in the path, as {@code reference/}
 * @param capability what the server must offer
 * @param object     the object in the messages, as {@code the reference r}
 * @param advice     what to do before trying an uncertain change again
 */
record PortableCall(Nuntius client, String route, String capability, String object, String advice) {
    private static final String NOTHING_CHANGED = "{\"error\":\"" + ServiceWire.NOTHING_CHANGED + "\"}";

    /** The only field of an answer. */
    static String value(String answer) {
        var fields = ServiceWire.parse(answer);
        if (fields.size() != 1) throw new IllegalArgumentException("Expected one value");
        return fields.get(0);
    }

    /** The answer of a change that gives nothing. */
    static Void nothing(String answer) {
        if (!answer.isEmpty()) throw new IllegalArgumentException("Unexpected answer");
        return null;
    }

    /** Runs {@code operation}; an interrupted caller gets a {@link LegioException} and keeps its interrupt flag. */
    <R> R now(String operation, boolean change, Function<String, R> read, Object... fields) {
        try {
            return waiting(operation, change, 0, read, fields);
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            throw failure(operation, change, interrupted);
        }
    }

    /** Runs an {@code operation} that the server may answer only after {@code wait} milliseconds. */
    <R> R waiting(String operation, boolean change, int wait, Function<String, R> read, Object... fields)
            throws InterruptedException {
        int status;
        String body;
        try {
            var response = client.portableOnce(route + operation, ServiceWire.fields(fields), wait, capability);
            status = response.statusCode();
            body = response.body();
            if (status == 200) return read.apply(Nuntius.text(response));
        } catch (IOException | IllegalArgumentException unreadable) {
            throw failure(operation, change, unreadable);
        }
        var refusal = new HttpStatusException(status, body);
        throw switch (status) {
            case 400 -> new IllegalArgumentException("The server refused the name or the value", refusal);
            case 409 -> new IllegalStateException("The cluster has no CP members", refusal);
            default -> {
                boolean certain =
                        status / 100 == 4 || status == 503 && body.strip().equals(NOTHING_CHANGED);
                yield failure(operation, change && !certain, refusal);
            }
        };
    }

    private LegioException failure(String operation, boolean uncertain, Exception cause) {
        return uncertain
                ? new UnknownOutcomeException(
                        "Unknown outcome of " + operation + " on " + object + ": it may be applied, once; " + advice,
                        cause)
                : new LegioException("Cannot " + operation + " " + object + ": " + cause.getMessage(), cause);
    }
}

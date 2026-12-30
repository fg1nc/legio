package io.fginc.legio.nuntius;

import io.fginc.legio.api.Capabilities;
import io.fginc.legio.api.LegioException;
import io.fginc.legio.api.LegioReference;
import io.fginc.legio.api.TextEntries;
import io.fginc.legio.api.UnknownOutcomeException;
import io.fginc.legio.api.UnsupportedCapabilityException;
import io.fginc.legio.api.protocol.ServiceWire;
import java.io.IOException;
import java.util.function.Function;

/**
 * A reference reached through a server. Each operation is sent once: the server retries it inside the
 * cluster, and a lost HTTP answer leaves the outcome of a change unknown.
 */
record RemoteReference(Nuntius client, String name) implements LegioReference<String> {
    private static final String NOTHING_CHANGED = "{\"error\":\"" + ServiceWire.NOTHING_CHANGED + "\"}";

    @Override
    public String get() {
        return call("get", false, RemoteReference::value, name);
    }

    @Override
    public void set(String value) {
        call(
                "set",
                true,
                answer -> {
                    if (!answer.isEmpty()) throw new IllegalArgumentException("Unexpected answer");
                    return null;
                },
                name,
                TextEntries.reference(value));
    }

    @Override
    public String getAndSet(String value) {
        return call("get-and-set", true, RemoteReference::value, name, TextEntries.reference(value));
    }

    @Override
    public boolean compareAndSet(String expected, String update) {
        return call(
                "compare-and-set",
                true,
                answer -> ServiceWire.flag(value(answer)),
                name,
                TextEntries.reference(expected),
                TextEntries.reference(update));
    }

    private static String value(String answer) {
        var fields = ServiceWire.parse(answer);
        if (fields.size() != 1) throw new IllegalArgumentException("Expected one value");
        return fields.getFirst();
    }

    private <R> R call(String operation, boolean change, Function<String, R> read, Object... fields) {
        int status;
        String body;
        try {
            var response = client.reference(operation, ServiceWire.fields(fields));
            status = response.statusCode();
            body = response.body();
            if (status == 200) return read.apply(Nuntius.text(response));
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            throw failure(operation, change, interrupted);
        } catch (IOException | IllegalArgumentException unreadable) {
            throw failure(operation, change, unreadable);
        }
        var refusal = new HttpStatusException(status, body);
        throw switch (status) {
            // A server that does not know the route has done nothing.
            case 404, 405 -> new UnsupportedCapabilityException(Capabilities.ATOMIC_REFERENCE, refusal);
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
                        "Unknown outcome of " + operation + " on the reference " + name + ": it may be applied, once;"
                                + " read the value before trying again",
                        cause)
                : new LegioException(
                        "Cannot " + operation + " the reference " + name + ": " + cause.getMessage(), cause);
    }
}

package io.fginc.legio.nuntius;

import io.fginc.legio.api.Capabilities;
import io.fginc.legio.api.DistributedObjects;
import io.fginc.legio.api.LegioException;
import io.fginc.legio.api.TextEntries;
import io.fginc.legio.api.UnknownOutcomeException;
import io.fginc.legio.api.protocol.ObjectsWire;
import io.fginc.legio.api.protocol.ServiceWire;
import java.io.IOException;
import java.util.function.Function;

/** The objects of the cluster, asked to one server. Each operation is sent once. */
record RemoteObjects(Nuntius client) implements DistributedObjects {
    private static final String NOTHING_CHANGED = "{\"error\":\"" + ServiceWire.NOTHING_CHANGED + "\"}";

    @Override
    public Inventory list() {
        return call("list", false, ObjectsWire::inventory, (Object) null);
    }

    @Override
    public Inventory list(String type) {
        return call("list", false, ObjectsWire::inventory, TextEntries.key(type));
    }

    @Override
    public Statistics statistics(String type, String name) {
        return call("statistics", false, ObjectsWire::statistics, TextEntries.key(type), TextEntries.value(name));
    }

    @Override
    public boolean destroy(String type, String name) {
        return call(
                "destroy",
                true,
                answer -> ServiceWire.flag(ServiceWire.parse(answer).get(0)),
                TextEntries.key(type),
                TextEntries.value(name));
    }

    private <R> R call(String operation, boolean change, Function<String, R> read, Object... fields) {
        int status;
        String body;
        try {
            var response =
                    client.portableOnce("object/" + operation, ServiceWire.fields(fields), 0, Capabilities.OBJECTS);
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
            case 400 -> new IllegalArgumentException("The server refused the type or the name", refusal);
            case 409 -> new IllegalStateException("The object is in use: nothing changed", refusal);
            default -> {
                boolean certain =
                        status / 100 == 4 || status == 503 && body.strip().equals(NOTHING_CHANGED);
                yield failure(operation, change && !certain, refusal);
            }
        };
    }

    private static LegioException failure(String operation, boolean uncertain, Exception cause) {
        return uncertain
                ? new UnknownOutcomeException(
                        "Unknown outcome of a destruction: the object may be destroyed, whole or in part. Call again",
                        cause)
                : new LegioException("Cannot " + operation + " the objects: " + cause.getMessage(), cause);
    }
}

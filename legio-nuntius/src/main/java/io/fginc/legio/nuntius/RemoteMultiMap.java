package io.fginc.legio.nuntius;

import io.fginc.legio.api.Capabilities;
import io.fginc.legio.api.LegioException;
import io.fginc.legio.api.LegioMultiMap;
import io.fginc.legio.api.TextEntries;
import io.fginc.legio.api.UnknownOutcomeException;
import io.fginc.legio.api.protocol.ServiceWire;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.List;

/** Text multimap over HTTP, with the exceptions of the maps. The key ends the path, a value is the body. */
record RemoteMultiMap(Nuntius client, String name) implements LegioMultiMap<String, String> {
    /** A read has no body. A write always has one, empty for {@code removeAll}. */
    private String call(String operation, String key, String body, String options) {
        String path = "multimap/" + Nuntius.segment(name) + "/" + operation + "/"
                + Nuntius.segment(TextEntries.key(key)) + options;
        try {
            return client.structure(path, body, 0, Capabilities.MULTIMAP);
        } catch (HttpStatusException refused) {
            if (refused.statusCode() == 409 && operation.equals("add"))
                throw new IllegalStateException(
                        "The key is full: " + refused.body().strip(), refused);
            throw failure(body != null && refused.statusCode() >= 500, operation, refused);
        } catch (IOException lost) {
            throw failure(body != null, operation, lost);
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            throw failure(body != null, operation, interrupted);
        }
    }

    private LegioException failure(boolean unknown, String operation, Exception cause) {
        return unknown
                ? new UnknownOutcomeException(name, operation, cause)
                : new LegioException(cause.getMessage(), cause);
    }

    private boolean change(String operation, String key, String value) {
        return switch (call(operation, key, TextEntries.value(value), "")) {
            case "true" -> true;
            case "false" -> false;
            default -> throw failure(true, operation, new IOException("Expected a boolean"));
        };
    }

    /** No key can hold such a value, and the server would refuse its size without looking further. */
    private static boolean oversized(String value) {
        return value.length() > MAX_BYTES / 3 && value.getBytes(StandardCharsets.UTF_8).length > MAX_BYTES;
    }

    @Override
    public boolean add(String key, String value) {
        if (oversized(value)) throw new IllegalStateException("A key holds at most " + MAX_BYTES + " bytes of values");
        return change("add", key, value);
    }

    @Override
    public List<String> values(String key) {
        return ServiceWire.parse(call("values", key, null, "?format=fields"));
    }

    @Override
    public int count(String key) {
        return Integer.parseInt(call("count", key, null, ""));
    }

    @Override
    public boolean remove(String key, String value) {
        return !oversized(value) && change("remove", key, value);
    }

    @Override
    public List<String> removeAll(String key) {
        return ServiceWire.parse(call("removeAll", key, "", "?format=fields"));
    }
}

package io.fginc.legio.nuntius;

import io.fginc.legio.api.Capabilities;
import io.fginc.legio.api.LegioException;
import io.fginc.legio.api.LegioList;
import io.fginc.legio.api.UnknownOutcomeException;
import io.fginc.legio.api.protocol.ListWire;
import java.io.IOException;

/** Text list over HTTP, with the exceptions of a member. */
record RemoteList(Nuntius client, String name) implements LegioList<String> {
    /** A read has no body. A write always has one, empty for {@code remove}. */
    private String call(String operation, String options, String body) {
        try {
            String answer = client.structure(
                    "list/" + Nuntius.segment(name) + "/" + operation + options, body, 0, Capabilities.LIST);
            if (answer == null) throw new IOException("Expected an answer");
            return answer;
        } catch (HttpStatusException refused) {
            String reason = refused.body().strip();
            if (refused.statusCode() == 416) throw outside(reason, refused);
            if (refused.statusCode() == 409) {
                if (body == null) throw ListWire.moved(name);
                throw new IllegalStateException("The list is full: " + reason, refused);
            }
            throw failure(body != null && refused.statusCode() >= 500, operation, refused);
        } catch (IOException lost) {
            throw failure(body != null, operation, lost);
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            throw failure(body != null, operation, interrupted);
        }
    }

    private static IndexOutOfBoundsException outside(String reason, Exception cause) {
        var outside = new IndexOutOfBoundsException(reason);
        outside.initCause(cause);
        return outside;
    }

    private LegioException failure(boolean unknown, String operation, Exception cause) {
        return unknown
                ? new UnknownOutcomeException(name, operation, cause)
                : new LegioException(cause.getMessage(), cause);
    }

    /** The server would refuse an oversized element without looking further. */
    private static String checked(String element) {
        ListWire.element(element);
        return element;
    }

    private static String at(int index) {
        return "?index=" + ListWire.index(index);
    }

    @Override
    public int add(String element) {
        String index = call("add", "", checked(element));
        try {
            return Integer.parseInt(index);
        } catch (NumberFormatException unexpected) {
            throw failure(true, "add", unexpected);
        }
    }

    @Override
    public void add(int index, String element) {
        call("insert", at(index), checked(element));
    }

    @Override
    public String get(int index) {
        return call("get", at(index), null);
    }

    @Override
    public String set(int index, String element) {
        return call("set", at(index), checked(element));
    }

    @Override
    public String remove(int index) {
        return call("remove", at(index), "");
    }

    @Override
    public int size() {
        return Integer.parseInt(call("size", "", null));
    }

    @Override
    public Page<String> page(String cursor, int limit) {
        String options = "?limit=" + ListWire.limit(limit) + "&format=fields";
        if (cursor != null) options += "&cursor=" + ListWire.position(cursor).cursor();
        return ListWire.page(call("page", options, null));
    }
}

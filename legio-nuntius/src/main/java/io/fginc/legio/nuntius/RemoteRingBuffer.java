package io.fginc.legio.nuntius;

import io.fginc.legio.api.Capabilities;
import io.fginc.legio.api.LegioException;
import io.fginc.legio.api.LegioRingBuffer;
import io.fginc.legio.api.Services;
import io.fginc.legio.api.TextEntries;
import io.fginc.legio.api.UnknownOutcomeException;
import io.fginc.legio.api.protocol.RingBufferWire;
import java.io.IOException;
import java.time.Duration;

/** Text ring buffer over HTTP, with the exceptions of a member. */
record RemoteRingBuffer(Nuntius client, String name, int capacity) implements LegioRingBuffer<String> {
    RemoteRingBuffer {
        TextEntries.mapName(name);
        RingBufferWire.capacity(capacity);
    }

    /** A null element makes it a read. */
    private String call(String operation, String options, String element, int wait) throws InterruptedException {
        String path = Nuntius.base("ringbuffer", name) + operation + "?ringCapacity=" + capacity + options;
        try {
            return client.structure(path, element, wait, Capabilities.RINGBUFFER);
        } catch (HttpStatusException refused) {
            // The arguments are valid here: what the server refuses is a capacity other than the one stored.
            if (refused.statusCode() == 400)
                throw new IllegalArgumentException(
                        "Refused capacity " + capacity + ": " + refused.body().strip(), refused);
            if (refused.statusCode() == 410 && element == null)
                throw RingBufferWire.gone(name, refused.body().strip());
            throw failure(operation, refused, element != null && refused.statusCode() >= 500);
        } catch (IOException lost) {
            throw failure(operation, lost, element != null);
        }
    }

    private String now(String operation, String options, String element) {
        try {
            return call(operation, options, element, 0);
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            throw failure(operation, interrupted, element != null);
        }
    }

    private LegioException failure(String operation, Exception cause, boolean unknown) {
        return unknown
                ? new UnknownOutcomeException(name, operation, cause)
                : new LegioException(cause.getMessage(), cause);
    }

    private static String options(long from, int max) {
        RingBufferWire.range(from, max);
        return "&from=" + from + "&max=" + max + "&format=fields";
    }

    @Override
    public long add(String element, Overflow overflow) {
        RingBufferWire.element(element);
        String option = switch (overflow) {
            case OVERWRITE_OLDEST -> "&overflow=overwrite";
            case REFUSE -> "&overflow=refuse";
        };
        String answer = now("add", option, element);
        try {
            return Long.parseLong(answer);
        } catch (NumberFormatException unexpected) {
            throw failure("add", unexpected, true);
        }
    }

    @Override
    public Batch<String> read(long from, int max) {
        return RingBufferWire.batch(now("read", options(from, max), null));
    }

    @Override
    public Batch<String> read(long from, int max, Duration timeout) throws InterruptedException {
        int wait = Services.waitMillis(timeout);
        String options = options(from, max) + "&timeoutMillis=" + wait;
        if (Thread.interrupted()) throw new InterruptedException();
        return RingBufferWire.batch(call("read", options, null, wait));
    }

    @Override
    public Bounds bounds() {
        return RingBufferWire.bounds(now("bounds", "&format=fields", null));
    }
}

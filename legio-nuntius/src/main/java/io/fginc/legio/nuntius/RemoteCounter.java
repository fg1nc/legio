package io.fginc.legio.nuntius;

import io.fginc.legio.api.CounterSession;
import io.fginc.legio.api.Services;
import io.fginc.legio.api.protocol.ServiceWire;
import java.io.IOException;

/** A counter of the contacted server. A session moves between the servers of the client. */
record RemoteCounter(Nuntius client, String name, String base) implements Services.Counter, CounterSession.Copy {
    @Override
    public long get() throws IOException, InterruptedException {
        return Long.parseLong(client.structure(base + "get", null, 0));
    }

    @Override
    public long addAndGet(long delta) throws IOException, InterruptedException {
        return Long.parseLong(client.structure(base + "add", Long.toString(delta), 0));
    }

    @Override
    public CounterSession session() {
        return CounterSession.on(this);
    }

    @Override
    public CounterSession.Reading read(String observation) throws IOException, InterruptedException {
        return reading(client.counterSession(name, base + "sessionGet", observation));
    }

    @Override
    public CounterSession.Reading add(long delta, String observation) throws IOException, InterruptedException {
        return reading(client.counterSession(name, base + "sessionAdd?delta=" + delta, observation));
    }

    private static CounterSession.Reading reading(String answer) throws IOException {
        try {
            var fields = ServiceWire.parse(answer);
            if (fields.size() == 2 && fields.get(1) != null)
                return new CounterSession.Reading(Long.parseLong(fields.get(0)), fields.get(1));
        } catch (IllegalArgumentException unreadable) {
            throw new IOException("Unexpected counter response", unreadable);
        }
        throw new IOException("Unexpected counter response");
    }
}

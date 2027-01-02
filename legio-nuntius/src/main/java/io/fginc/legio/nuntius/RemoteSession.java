package io.fginc.legio.nuntius;

import static io.fginc.legio.api.protocol.ServiceWire.fields;
import static io.fginc.legio.api.protocol.ServiceWire.parse;
import static io.fginc.legio.operations.ComputeWire.lines;

import io.fginc.legio.api.Capabilities;
import io.fginc.legio.api.Coordination;
import io.fginc.legio.api.Coordination.Update;
import io.fginc.legio.api.protocol.ServiceWire;
import io.fginc.legio.operations.ComputeWire;
import java.io.IOException;
import java.time.Duration;
import java.util.List;

final class RemoteSession implements Coordination {
    private final Nuntius client;
    private final java.net.URI owner;
    private final String ticket;
    private volatile boolean closed;

    RemoteSession(Nuntius client, java.net.URI owner, String ticket) {
        this.owner = owner;
        this.client = client;
        this.ticket = ticket;
    }

    private String call(String operation, String body) throws IOException, InterruptedException {
        return call("cp/" + operation, body, null, 0);
    }

    /** One operation of the semaphores that an older server does not have. */
    private String permits(String operation, String body) throws IOException, InterruptedException {
        return call("cp-semaphore/" + operation, body, Capabilities.CP_SEMAPHORE_PERMITS, 0);
    }

    /** One write of the CP maps that an older server does not have. */
    private String map(String operation, String body) throws IOException, InterruptedException {
        return call("cp-map/" + operation, body, Capabilities.CP_MAP_WRITES, 0);
    }

    private String call(String path, String body, String capability, int wait)
            throws IOException, InterruptedException {
        if (closed) throw new Coordination.Lost();
        try {
            return client.portable(path, body, ticket, owner, capability, wait);
        } catch (HttpStatusException failure) {
            if (failure.statusCode() != 410) throw failure;
            closed = true;
            client.forget(this);
            throw new Coordination.Lost();
        }
    }

    public synchronized void close() throws IOException {
        if (closed) return;
        closed = true;
        client.forget(this);
        try {
            client.portable("cp/close", "", ticket, owner);
        } catch (HttpStatusException failure) {
            if (failure.statusCode() != 410) throw failure;
        } catch (InterruptedException stopped) {
            Thread.currentThread().interrupt();
            throw new IOException("Session close interrupted", stopped);
        }
    }

    @Override
    public void renew() throws IOException, InterruptedException {
        call("renew", fields());
    }

    @Override
    public long tryLock(String name, Duration timeout) throws IOException, InterruptedException {
        int wait = io.fginc.legio.api.Services.waitMillis(timeout);
        return Long.parseLong(ComputeWire.read(call("cp/try-lock", fields(name, wait), null, wait), 1)
                .get(0));
    }

    @Override
    public void unlock(String name) throws IOException, InterruptedException {
        call("unlock", fields(name));
    }

    @Override
    public boolean isLocked(String name) throws IOException, InterruptedException {
        return ServiceWire.flag(
                ComputeWire.read(call("is-locked", fields(name)), 1).get(0));
    }

    @Override
    public boolean initSemaphore(String name, int permits) throws IOException, InterruptedException {
        return ServiceWire.flag(ComputeWire.read(call("init-semaphore", fields(name, permits)), 1)
                .get(0));
    }

    @Override
    public boolean tryAcquire(String name, int permits, Duration timeout) throws IOException, InterruptedException {
        int wait = io.fginc.legio.api.Services.waitMillis(timeout);
        return ServiceWire.flag(ComputeWire.read(call("cp/try-acquire", fields(name, permits, wait), null, wait), 1)
                .get(0));
    }

    @Override
    public void release(String name, int permits) throws IOException, InterruptedException {
        call("release", fields(name, permits));
    }

    @Override
    public int availablePermits(String name) throws IOException, InterruptedException {
        return Integer.parseInt(
                ComputeWire.read(call("available-permits", fields(name)), 1).get(0));
    }

    @Override
    public int drainPermits(String name) throws IOException, InterruptedException {
        return Integer.parseInt(
                ComputeWire.read(permits("drain", fields(name)), 1).get(0));
    }

    @Override
    public void increasePermits(String name, int permits) throws IOException, InterruptedException {
        permits("increase", fields(name, notNegative(permits)));
    }

    @Override
    public void reducePermits(String name, int permits) throws IOException, InterruptedException {
        permits("reduce", fields(name, notNegative(permits)));
    }

    private static int notNegative(int permits) {
        if (permits < 0) throw new IllegalArgumentException("permits must not be negative: " + permits);
        return permits;
    }

    @Override
    public long get(String name) throws IOException, InterruptedException {
        return Long.parseLong(ComputeWire.read(call("get", fields(name)), 1).get(0));
    }

    @Override
    public void set(String name, long value) throws IOException, InterruptedException {
        call("set", fields(name, value));
    }

    @Override
    public long addAndGet(String name, long delta) throws IOException, InterruptedException {
        return Long.parseLong(
                ComputeWire.read(call("add-and-get", fields(name, delta)), 1).get(0));
    }

    @Override
    public long getAndAdd(String name, long delta) throws IOException, InterruptedException {
        return Long.parseLong(
                ComputeWire.read(call("get-and-add", fields(name, delta)), 1).get(0));
    }

    @Override
    public boolean compareAndSet(String name, long expected, long update) throws IOException, InterruptedException {
        return ServiceWire.flag(ComputeWire.read(call("compare-and-set", fields(name, expected, update)), 1)
                .get(0));
    }

    @Override
    public String mapGet(String name, String key) throws IOException, InterruptedException {
        return ComputeWire.read(call("map-get", fields(name, key)), 1).get(0);
    }

    @Override
    public String mapPut(String name, String key, String value) throws IOException, InterruptedException {
        return ComputeWire.read(call("map-put", fields(name, key, value)), 1).get(0);
    }

    @Override
    public String mapRemove(String name, String key) throws IOException, InterruptedException {
        return ComputeWire.read(call("map-remove", fields(name, key)), 1).get(0);
    }

    @Override
    public boolean mapCompareAndSet(String name, String key, String expected, String update)
            throws IOException, InterruptedException {
        return ServiceWire.flag(ComputeWire.read(call("map-compare-and-set", fields(name, key, expected, update)), 1)
                .get(0));
    }

    @Override
    public String mapPutIfAbsent(String name, String key, String value) throws IOException, InterruptedException {
        return ComputeWire.read(map("put-if-absent", fields(name, key, value)), 1)
                .get(0);
    }

    @Override
    public void mapSet(String name, String key, String value) throws IOException, InterruptedException {
        map("set", fields(name, key, value));
    }

    @Override
    public void mapDelete(String name, String key) throws IOException, InterruptedException {
        map("delete", fields(name, key));
    }

    @Override
    public int mapSize(String name) throws IOException, InterruptedException {
        return Integer.parseInt(
                ComputeWire.read(call("map-size", fields(name)), 1).get(0));
    }

    @Override
    public List<String> mapKeys(String name) throws IOException, InterruptedException {
        return parse(call("map-keys", fields(name)));
    }

    @Override
    public boolean transact(List<Update> updates) throws IOException, InterruptedException {
        return ServiceWire.flag(ComputeWire.read(call("transact", fields(lines(updates, ComputeWire::encode))), 1)
                .get(0));
    }
}

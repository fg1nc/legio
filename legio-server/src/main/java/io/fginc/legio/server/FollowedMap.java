package io.fginc.legio.server;

import io.fginc.legio.LegioNode;
import io.fginc.legio.api.LegioException;
import io.fginc.legio.api.MapFollower;
import io.fginc.legio.api.MapPredicate;
import io.fginc.legio.api.Registration;
import io.fginc.legio.api.protocol.FollowWire;
import java.util.ArrayDeque;
import java.util.concurrent.TimeUnit;

/**
 * The lines of one stream {@code /events/follow/<map>}. A client that reads slowly holds the follower: the
 * members then drop what they cannot keep, and state the entries again later.
 */
final class FollowedMap implements MapFollower<String, String>, AutoCloseable {
    /** Characters that wait for the client; one more line goes past it. */
    static final int MAX_WAITING = 1 << 20;

    /** Guarded by {@code this}. */
    private final ArrayDeque<String> lines = new ArrayDeque<>();

    private long waiting;
    private boolean ended;
    private Registration registration;

    /** Returns once the members know the follower. */
    static FollowedMap open(LegioNode node, String map, MapPredicate predicate) {
        var followed = new FollowedMap();
        try {
            followed.registration = node.map(map).follow(predicate, followed);
        } catch (RuntimeException refused) {
            followed.end(); // releases a call already made
            throw refused;
        }
        return followed;
    }

    /** @return the next line, or {@code null} when none came in time */
    synchronized String poll(long timeout, TimeUnit unit) throws InterruptedException {
        long deadline = System.nanoTime() + unit.toNanos(timeout);
        while (lines.isEmpty() && !ended) {
            long left = deadline - System.nanoTime();
            if (left <= 0) return null;
            TimeUnit.NANOSECONDS.timedWait(this, left);
        }
        if (lines.isEmpty()) return null;
        String line = lines.removeFirst();
        waiting -= line.length();
        notifyAll();
        return line;
    }

    /** Characters that wait for the client. */
    synchronized long waiting() {
        return waiting;
    }

    /** Whether nothing comes any more. */
    synchronized boolean ended() {
        return ended && lines.isEmpty();
    }

    private synchronized void add(String line) {
        try {
            while (waiting > MAX_WAITING && !ended) wait();
        } catch (InterruptedException stopped) {
            Thread.currentThread().interrupt();
            end(); // a line is missing: the client starts again on another stream
        }
        if (ended) return;
        lines.addLast(line);
        waiting += line.length();
        notifyAll();
    }

    private synchronized void end() {
        ended = true;
        notifyAll();
    }

    @Override
    public void onEntry(int partition, String key, String value) {
        add(FollowWire.entry(partition, key, value));
    }

    @Override
    public void onRemoved(int partition, String key) {
        add(FollowWire.removed(partition, key));
    }

    @Override
    public void onStale(int partition) {
        add(FollowWire.stale(partition));
    }

    @Override
    public void onLoaded(int partition, int remaining) {
        add(FollowWire.loaded(partition, remaining));
    }

    @Override
    public void onUnreadable(int partition) {
        add(FollowWire.unreadable(partition));
    }

    /** The member stops: the client connects again, to another one. */
    @Override
    public void onEnd(LegioException cause) {
        end();
    }

    @Override
    public void close() {
        end();
        registration.close();
    }
}

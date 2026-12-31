package io.fginc.legio;

import io.fginc.legio.api.ItemEvent;
import io.fginc.legio.api.ItemListener;
import io.fginc.legio.api.MapPredicate;
import io.fginc.legio.api.Registration;
import io.fginc.legio.api.Services.Event;
import io.fginc.legio.api.Services.Kind;
import java.util.ArrayDeque;
import java.util.Queue;
import java.util.function.Function;

/** Local source used by the member, CLI and HTTP event stream. */
public interface LocalEvents extends io.fginc.legio.api.Services.Feed {
    @Override
    Event poll() throws InterruptedException;

    /** The changes of one key, filtered by its primary, or of the whole map with a null key. */
    static MapWatch watch(LegioMap<String, String> map, String key, boolean reconnect) {
        return watch(map, key, null, true, reconnect);
    }

    /**
     * The changes of one key, of the entries that match a predicate, or of the whole map when both are
     * null. Either is applied by the primaries.
     *
     * @param includeValue whether the events carry the old and new values
     * @param reconnect    announce first that events may have been lost since an earlier stream
     */
    static MapWatch watch(
            LegioMap<String, String> map, String key, MapPredicate where, boolean includeValue, boolean reconnect) {
        if (key != null && where != null) throw new IllegalArgumentException("Expected a key or a predicate");
        if (key != null) {
            io.fginc.legio.api.TextEntries.key(key);
            return new MapWatch(reconnect, watch -> map.addEntryListener(key, watch, includeValue));
        }
        if (where != null) {
            EntryPredicate<String, String> condition = QuerySupport.require().where(where.where());
            return new MapWatch(reconnect, watch -> map.addEntryListener(condition, watch, includeValue));
        }
        return new MapWatch(reconnect, watch -> map.addEntryListener(watch, includeValue));
    }

    /**
     * The changes that this member's copy of a replicated map shows, of one key, of the entries that match a
     * predicate, or of the whole map when both are null. The other parameters are those of the partitioned map.
     */
    static MapWatch watch(
            ReplicatedMap<String, String> map,
            String key,
            MapPredicate where,
            boolean includeValue,
            boolean reconnect) {
        if (key != null && where != null) throw new IllegalArgumentException("Expected a key or a predicate");
        if (key != null) {
            io.fginc.legio.api.TextEntries.key(key);
            return new MapWatch(reconnect, watch -> map.addEntryListener(key, watch, includeValue));
        }
        if (where != null) {
            EntryPredicate<String, String> condition = QuerySupport.require().where(where.where());
            return new MapWatch(reconnect, watch -> map.addEntryListener(condition, watch, includeValue));
        }
        return new MapWatch(reconnect, watch -> map.addEntryListener(watch, includeValue));
    }

    /**
     * The elements added to and removed from a queue or a set: an added one is the new value of its event, a
     * removed one the old value, and the key is null.
     *
     * @param source registers the listener it is given
     */
    static MapWatch items(Function<ItemListener<String>, Registration> source, boolean reconnect) {
        return new MapWatch(reconnect, watch -> source.apply(watch.items()));
    }

    /** First pause of a topic stream with nothing new; doubled after each empty read, up to {@link #IDLE_MAX_MS}. */
    long IDLE_MIN_MS = 100;

    /** Longest pause of an idle topic stream: the delay before a new message shows. */
    long IDLE_MAX_MS = 2_000;

    /**
     * Start at the oldest retained message (-1), or resume at the next expected sequence. The topic's
     * primary is read again at once after a message, then less and less often while nothing comes, up
     * to every {@value #IDLE_MAX_MS} ms: an idle stream costs the cluster a read every two seconds.
     */
    static LocalEvents subscribe(ReliableTopic<String> topic, long next) {
        return subscribe(topic, next, Thread::sleep);
    }

    /** How a topic stream waits between two reads: {@link Thread#sleep} outside tests. */
    @FunctionalInterface
    interface Pause {
        void sleep(long millis) throws InterruptedException;
    }

    static LocalEvents subscribe(ReliableTopic<String> topic, long next, Pause pause) {
        if (next < -1) throw new IllegalArgumentException("Invalid cursor");
        return new LocalEvents() {
            private volatile boolean closed;

            public void close() {
                closed = true;
            }

            private final Queue<Event> pending = new ArrayDeque<>();
            private long cursor = next;
            private long idle = IDLE_MIN_MS;

            @Override
            public Event poll() throws InterruptedException {
                if (closed) throw new IllegalStateException("Feed closed");
                if (Thread.interrupted()) throw new InterruptedException();
                if (!pending.isEmpty()) return pending.remove();
                var batch = topic.read(Math.max(0, cursor), 32);
                // An empty topic proves nothing: a member cut off from the copies sees one too. The
                // cursor still holds when they come back.
                if (cursor > 0 && batch.next() == 0) return idle();
                if (cursor > batch.next()) {
                    // The topic has restarted at a lower sequence.
                    cursor = batch.oldest();
                    return Event.lost(cursor, -1, -1);
                }
                long first = batch.first();
                if (cursor >= 0 && first > cursor) {
                    pending.add(Event.lost(first, -1, cursor < batch.start() ? -1 : first - cursor));
                }
                cursor = first;
                for (Object value : batch.messages()) {
                    if (!(value instanceof String message)) {
                        pending.add(Event.lost(++cursor, -1, 1));
                        continue;
                    }
                    pending.add(new Event(++cursor, Kind.MESSAGE, null, null, message, -1, 0));
                }
                if (pending.isEmpty()) return idle();
                idle = IDLE_MIN_MS;
                return pending.poll();
            }

            private Event idle() throws InterruptedException {
                pause.sleep(idle);
                idle = Math.min(IDLE_MAX_MS, idle * 2);
                return null;
            }
        };
    }

    /** Never block the listener thread on the terminal or a slow HTTP connection. */
    final class MapWatch implements LocalEvents, EntryListener<String, String> {
        private final Queue<Event> lines = new ArrayDeque<>();
        private long dropped;
        private boolean closed;
        private final Registration registration;

        private MapWatch(boolean reconnect, Function<MapWatch, Registration> register) {
            if (reconnect) lines.add(Event.lost(0, -1, -1));
            registration = register.apply(this);
        }

        @Override
        public void onEvent(EntryEvent<String, String> event) {
            EntryEvent<?, ?> raw = event;
            if (!(raw.key() instanceof String) || !printable(raw.oldValue()) || !printable(raw.newValue())) {
                enqueue(Event.lost(0, -1, 1), true);
                return;
            }
            enqueue(
                    new Event(
                            0,
                            Kind.valueOf(event.type().name()),
                            event.key(),
                            event.oldValue(),
                            event.newValue(),
                            -1,
                            0),
                    false);
        }

        private ItemListener<String> items() {
            return new ItemListener<>() {
                @Override
                public void onEvent(ItemEvent<String> event) {
                    Object value = ((ItemEvent<?>) event).value();
                    if (!printable(value)) {
                        onLost(1);
                        return;
                    }
                    boolean added = event.type() == ItemEvent.Type.ADDED;
                    String text = (String) value;
                    var kind = Kind.valueOf(event.type().name());
                    enqueue(new Event(0, kind, null, added ? null : text, added ? text : null, -1, 0), false);
                }

                @Override
                public void onLost(long count) {
                    enqueue(Event.lost(0, -1, count), true);
                }
            };
        }

        private static boolean printable(Object value) {
            return value == null || value instanceof String;
        }

        @Override
        public void onLost(EventsLost loss) {
            enqueue(Event.lost(0, loss.partition(), loss.count()), true);
        }

        // Drain older entries before the gap marker. Never deliver stale changes after it.
        private synchronized void enqueue(Event line, boolean gap) {
            if (lines.size() == 256 || dropped != 0) {
                dropped = gap || dropped < 0 ? -1 : dropped + 1;
                return;
            }
            lines.add(line);
            notifyAll();
        }

        @Override
        public synchronized Event poll() throws InterruptedException {
            if (!closed && lines.isEmpty() && dropped == 0) wait(1000);
            if (closed) throw new IllegalStateException("Feed closed");
            if (Thread.interrupted()) throw new InterruptedException();
            if (!lines.isEmpty()) return lines.remove();
            if (dropped == 0) return null;
            long count = dropped;
            dropped = 0;
            return Event.lost(0, -1, count);
        }

        @Override
        public void close() {
            synchronized (this) {
                if (closed) return;
                closed = true;
                notifyAll();
            }
            registration.close();
        }
    }
}

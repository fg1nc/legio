package io.fginc.legio.collections;

import io.fginc.legio.EntryEvent.Type;
import io.fginc.legio.MemberContext;
import io.fginc.legio.api.Registration;
import io.fginc.legio.api.TextEntries;
import io.fginc.legio.api.TopicListener;
import io.fginc.legio.api.TopicMessage;
import io.fginc.legio.collections.api.LiveTopic;
import io.fginc.legio.engine.EngineHost;
import io.fginc.legio.spi.Serializer;
import io.fginc.legio.spi.ServiceDirectory.Capability;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.CancellationException;
import java.util.concurrent.ExecutionException;

/// One optional service per member. No shared subscription registry or persistent log.
/// The member service protocol already checks the target generation and bounds both fields.
public final class LiveTopics implements EngineHost.Provider, EngineHost.Engine {
    private static final String PUBLISH = "publish/";
    private final Map<String, List<LocalListener>> listeners = new HashMap<>();
    private EngineHost host;
    private volatile boolean closed;

    @Override
    public Capability capability() {
        return LiveTopic.SERVICE;
    }

    @Override
    public EngineHost.Engine bind(EngineHost host, List<EngineHost.Engine> dependencies) {
        this.host = host;
        return this;
    }

    private static String validate(String name) {
        if (name.length() > 128 - PUBLISH.length()) throw new IllegalArgumentException("Topic name too long");
        return TextEntries.mapName(name);
    }

    public <E> LiveTopic<E> topic(MemberContext context, String name) {
        checkOpen();
        return new Channel<>(context, validate(name));
    }

    private void checkOpen() {
        if (closed) throw new IllegalStateException("Live topic service is closed");
    }

    private final class Channel<E> implements LiveTopic<E> {
        private final MemberContext context;
        private final String name;

        private Channel(MemberContext context, String name) {
            this.context = context;
            this.name = name;
        }

        @Override
        public Publication publish(E message) throws InterruptedException {
            checkOpen();
            byte[] payload = context.serializer().toBytes(Objects.requireNonNull(message));
            if (payload.length > host.maxItemBytes()) throw new IllegalArgumentException("Message too large");
            var directory = host.directory();
            var requests = directory.targets(SERVICE).stream()
                    .map(target -> directory.request(target, PUBLISH + name, payload))
                    .toList();
            int confirmed = 0;
            for (var request : requests) {
                try {
                    host.scheduler().await(request);
                    confirmed++;
                } catch (ExecutionException | CancellationException unavailable) {
                    // A stale generation, a refusal or a lost reply. Never resend.
                }
            }
            return new Publication(requests.size(), confirmed);
        }

        @Override
        public Registration addMessageListener(int capacity, TopicListener<E> listener) {
            if (capacity < 1 || capacity > LocalListener.MAX_CHANGES)
                throw new IllegalArgumentException("Invalid capacity");
            var sink = new Delivery<>(context.serializer(), Objects.requireNonNull(listener));
            var queue = new LocalListener(name, host.scheduler(), null, false, sink, capacity);
            return register(name, queue);
        }
    }

    private synchronized Registration register(String name, LocalListener queue) {
        checkOpen();
        listeners.computeIfAbsent(name, ignored -> new ArrayList<>()).add(queue);
        return () -> unregister(name, queue);
    }

    private synchronized void unregister(String name, LocalListener queue) {
        queue.close();
        var subscribers = listeners.get(name);
        if (subscribers != null && subscribers.remove(queue) && subscribers.isEmpty()) listeners.remove(name);
    }

    @Override
    public synchronized byte[] handle(Request request) {
        checkOpen();
        if (!request.operation().startsWith(PUBLISH)) throw new IllegalArgumentException("Invalid live topic request");
        String name = validate(request.operation().substring(PUBLISH.length()));
        var subscribers = listeners.get(name);
        if (subscribers != null) {
            // Like a local set addition, the serialized element is the entire event.
            var payload = ByteBuffer.wrap(request.payload());
            for (var queue : subscribers) queue.offer(payload, Type.ADDED, null, null);
        }
        return new byte[0];
    }

    @Override
    public synchronized void close() {
        closed = true;
        for (var subscribers : listeners.values()) subscribers.forEach(LocalListener::close);
        listeners.clear();
    }

    // Only the registration's task decodes messages and invokes user code.
    private static final class Delivery<E> implements LocalListener.Sink {
        private final Serializer serializer;
        private final TopicListener<E> listener;
        private long next;

        Delivery(Serializer serializer, TopicListener<E> listener) {
            this.serializer = serializer;
            this.listener = listener;
        }

        @Override
        @SuppressWarnings("unchecked")
        public void changed(LocalListener.Change change) {
            E value;
            try {
                value = (E) serializer.fromBytes(change.key().clone());
            } catch (RuntimeException | LinkageError unreadable) {
                lost(1);
                return;
            }
            listener.onMessage(new TopicMessage<>(next++, value));
        }

        @Override
        public void lost(long count) {
            next += count;
            listener.onLost(next, count);
        }
    }
}

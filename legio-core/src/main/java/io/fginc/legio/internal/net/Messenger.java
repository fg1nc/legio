package io.fginc.legio.internal.net;

import io.fginc.legio.internal.time.HybridClock;
import io.fginc.legio.internal.time.Scheduler;
import io.fginc.legio.spi.Address;
import io.fginc.legio.spi.BoundedInput;
import io.fginc.legio.spi.MapJournal.JournalRefusal;
import io.fginc.legio.spi.Message;
import io.fginc.legio.spi.MessageType;
import io.fginc.legio.spi.Transport;
import io.fginc.legio.spi.TransportFactory;
import java.io.ByteArrayOutputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.net.ConnectException;
import java.time.Duration;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeoutException;
import java.util.function.Consumer;

/**
 * Typed messaging over a {@link Transport}: encodes messages, routes each incoming request to the
 * handler registered for its class, and decodes responses.
 *
 * <p>Payload: {@code short type id | long timestamp | message fields}. Every message class used on
 * the wire, request or response, must be registered before {@link #start()}. The timestamp is the
 * sender's {@link HybridClock} at sending; every message received, request or response, advances
 * the local clock with it, so a write caused by a message is dated after everything its sender knew.
 *
 * <p>A message is read to its last byte or refused: bytes left mean that the two sides do not
 * agree on its fields.
 *
 * <p>No payload goes over {@code maxMessageBytes}, the limit the transport also applies. A request
 * above it fails at once with {@link MessageTooLarge}, before anything is sent; a response above it
 * is replaced by a {@link Failure} that says so, and the caller gets that.
 */
public final class Messenger {

    /** Serves one request type. May block; a thrown exception becomes a {@link Failure} response. */
    @FunctionalInterface
    public interface Handler<T extends Message> {
        Message handle(T request) throws Exception;
    }

    private static final System.Logger LOG = System.getLogger(Messenger.class.getName());

    /**
     * Bytes a message that carries many items (entries, keys, events, blocks) holds before its last
     * item: lists, batches, copies and repairs stop at it and send the rest in the next message.
     * One item larger than this goes alone.
     */
    public static final int PIECE_BYTES = 1 << 20;

    private final Transport transport;
    private final Scheduler scheduler;
    private final Duration callTimeout;
    private final HybridClock clock;
    private final int maxMessageBytes;
    private final Map<Integer, MessageType<?>> byId = new ConcurrentHashMap<>();
    private final Map<Class<?>, MessageType<?>> byClass = new ConcurrentHashMap<>();
    private final Map<Class<?>, Handler<?>> handlers = new ConcurrentHashMap<>();
    private volatile boolean stopped;
    private volatile Consumer<Address> failures = peer -> {};

    /** A messenger with the default limit, {@link TransportFactory.Settings#DEFAULT_MESSAGE_BYTES}. */
    public Messenger(Transport transport, Scheduler scheduler, Duration callTimeout, HybridClock clock) {
        this(transport, scheduler, callTimeout, clock, TransportFactory.Settings.DEFAULT_MESSAGE_BYTES);
    }

    /**
     * @param scheduler       serves the waits of {@link #call}
     * @param maxMessageBytes largest payload sent, request or response; the one the transport was
     *                        opened with
     */
    public Messenger(
            Transport transport, Scheduler scheduler, Duration callTimeout, HybridClock clock, int maxMessageBytes) {
        this.transport = transport;
        this.scheduler = scheduler;
        this.callTimeout = callTimeout;
        this.clock = clock;
        this.maxMessageBytes = maxMessageBytes;
        register(Ack.TYPE);
        register(Failure.TYPE);
    }

    /** Declares a message type that is only ever a response. */
    public <T extends Message> void register(MessageType<T> type) {
        MessageType<?> previous = byId.putIfAbsent(type.id(), type);
        if (previous != null && previous != type) {
            throw new IllegalStateException("Message id " + type.id() + " used by "
                    + previous.type().getSimpleName() + " and " + type.type().getSimpleName());
        }
        byClass.put(type.type(), type);
    }

    /** Declares a request type and the handler serving it. */
    public <T extends Message> void register(MessageType<T> type, Handler<T> handler) {
        register(type);
        handlers.put(type.type(), handler);
    }

    /**
     * Tells {@code listener} the address of a peer each time a request to it fails otherwise than by
     * running out of time: its link broke or could not open. Called on the thread that fails the
     * request, possibly the sender's own under its locks: it must neither wait nor take a lock.
     */
    public void onLinkFailure(Consumer<Address> listener) {
        failures = listener;
    }

    public void start() {
        transport.start(this::dispatch);
    }

    /** Requests answered after this call get a {@link Failure}. */
    public void stop() {
        stopped = true;
    }

    /** Largest payload this messenger sends, request or response. */
    public int maxMessageBytes() {
        return maxMessageBytes;
    }

    /** What a message holds besides the one item it carries whole: names, ids, stamps, framing. */
    public static final int ITEM_MARGIN = 128 << 10;

    /**
     * Largest item a message carries whole, an entry, a task, a command or a result: {@link
     * #maxMessageBytes()} less {@link #ITEM_MARGIN} for the rest of the message.
     */
    public int maxItemBytes() {
        return maxMessageBytes - ITEM_MARGIN;
    }

    /** Sends a request; the future fails when no response comes within the call timeout. */
    public CompletableFuture<Message> request(Address to, Message message) {
        return request(to, message, callTimeout);
    }

    /** Sends a request; the future fails when no response comes within {@code timeout}. */
    public CompletableFuture<Message> request(Address to, Message message, Duration timeout) {
        byte[] payload;
        try {
            payload = encode(message);
        } catch (IOException e) {
            return CompletableFuture.failedFuture(e);
        }
        if (payload.length > maxMessageBytes) {
            return CompletableFuture.failedFuture(
                    new MessageTooLarge(message.getClass().getSimpleName() + " of " + payload.length + " bytes to " + to
                            + " exceeds maxMessageBytes (" + maxMessageBytes + " bytes); it was not sent"));
        }
        return transport.request(to, payload, timeout).handle((bytes, error) -> {
            if (error != null) {
                CompletionException failure =
                        error instanceof CompletionException c ? c : new CompletionException(error);
                Throwable cause = failure.getCause();
                // A peer that refuses this node's credentials is alive.
                if (!(cause instanceof TimeoutException) && !(cause instanceof HandshakeException)) {
                    failures.accept(to);
                }
                throw failure;
            }
            try {
                return explain(to, message, decode(bytes));
            } catch (OutOfMemoryError e) {
                throw new CompletionException(new IOException("No heap to decode the response of " + to, e));
            } catch (IOException e) {
                throw new CompletionException(e);
            }
        });
    }

    /**
     * A peer that does not know the type of {@code request} answers the {@link Failure} {@link
     * #dispatch} makes of {@link #unknownType}; it runs an earlier generation. That answer is
     * replaced by one saying so.
     */
    private Message explain(Address to, Message request, Message response) {
        if (response instanceof Failure f) {
            MessageType<?> type = byClass.get(request.getClass());
            if (f.message().equals(unknownType(type.id()).toString())) {
                return new Failure(to + " does not know " + type.type().getSimpleName() + " (message type " + type.id()
                        + "): it runs an earlier Legio version; upgrade every member to use this feature");
            }
        }
        return response;
    }

    /**
     * The error of a message type this node does not know. Its text is part of the protocol: every
     * generation answers it, and a later generation recognizes it in {@link #explain}.
     */
    private static IOException unknownType(int id) {
        return new IOException("unknown message type " + id);
    }

    /**
     * Blocking request; a {@link Failure} response becomes an IOException. Throws {@link Undelivered}
     * when {@code to} certainly did not run the request: the transport could not reach it
     * ({@link ConnectException}, see {@link Transport#request}), or it was stopping.
     */
    public Message call(Address to, Message message) throws IOException {
        return await(to, request(to, message));
    }

    /** Waits for the answer of a {@link #request} already sent to {@code to}, and fails as {@link #call}. */
    public Message await(Address to, CompletableFuture<Message> sent) throws IOException {
        try {
            Message response = scheduler.await(sent);
            if (response instanceof Failure f) {
                if (Failure.NODE_STOPPED.equals(f.message())) {
                    throw new Undelivered(to + " is stopping and did not run the request", null);
                }
                throw new IOException(to + " failed: " + f.message());
            }
            return response;
        } catch (ExecutionException e) {
            Throwable cause = e.getCause() instanceof UncheckedIOException u ? u.getCause() : e.getCause();
            if (cause instanceof ConnectException refused) {
                throw new Undelivered("Could not reach " + to + ": " + refused.getMessage(), refused);
            }
            throw cause instanceof IOException io ? io : new IOException(cause);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IOException("interrupted", e);
        }
    }

    /** Fire and forget: failures are logged at debug level. */
    public void send(Address to, Message message) {
        request(to, message).whenComplete((r, e) -> {
            if (e != null) {
                LOG.log(
                        System.Logger.Level.DEBUG,
                        () -> "Could not send " + message.getClass().getSimpleName() + " to " + to + ": "
                                + e.getClass().getSimpleName());
            }
        });
    }

    private byte[] dispatch(byte[] payload) {
        Message response;
        try {
            Message request = decode(payload);
            response = stopped ? new Failure(Failure.NODE_STOPPED) : serve(request);
        } catch (JournalRefusal refused) {
            // The journal logs the original sync failure and rate-limits subsequent warnings.
            response = new Failure(refused.toString());
        } catch (Exception | OutOfMemoryError e) {
            // Out of memory for one request (a huge but well-formed message): it fails, the node goes on.
            LOG.log(System.Logger.Level.WARNING, "Request failed", e);
            response = new Failure(e.toString());
        }
        try {
            byte[] encoded = encode(response);
            if (encoded.length <= maxMessageBytes) {
                return encoded;
            }
            String refusal = "Response " + response.getClass().getSimpleName() + " of " + encoded.length
                    + " bytes exceeds maxMessageBytes (" + maxMessageBytes + " bytes); it was not sent";
            LOG.log(System.Logger.Level.WARNING, refusal);
            return encode(new Failure(refusal));
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    @SuppressWarnings("unchecked")
    private <T extends Message> Message serve(T request) throws Exception {
        Handler<T> handler = (Handler<T>) handlers.get(request.getClass());
        if (handler == null) {
            return new Failure("no handler for " + request.getClass().getSimpleName());
        }
        Message response = handler.handle(request);
        return response != null ? response : new Ack();
    }

    private byte[] encode(Message message) throws IOException {
        MessageType<?> type = byClass.get(message.getClass());
        if (type == null) {
            throw new IOException("unregistered message " + message.getClass().getName());
        }
        ByteArrayOutputStream buffer = new ByteArrayOutputStream(64);
        DataOutputStream out = new DataOutputStream(buffer);
        out.writeShort(type.id());
        out.writeLong(clock.now());
        message.write(out);
        out.flush();
        return buffer.toByteArray();
    }

    private Message decode(byte[] payload) throws IOException {
        BoundedInput in = new BoundedInput(payload);
        int id = in.readShort();
        MessageType<?> type = byId.get(id);
        if (type == null) {
            throw unknownType(id);
        }
        clock.update(in.readLong());
        Message message = type.reader().read(in);
        if (in.remaining() > 0) {
            throw new IOException("Malformed message: " + in.remaining() + " bytes left after "
                    + type.type().getSimpleName() + " (message type " + id + ")");
        }
        return message;
    }
}

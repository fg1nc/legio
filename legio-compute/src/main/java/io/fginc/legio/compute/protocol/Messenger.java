package io.fginc.legio.compute.protocol;

import io.fginc.legio.Member;
import io.fginc.legio.engine.EngineHost;
import io.fginc.legio.spi.BoundedInput;
import io.fginc.legio.spi.MemberService;
import io.fginc.legio.spi.ServiceDirectory.Capability;
import io.fginc.legio.spi.ServiceDirectory.Target;
import java.io.ByteArrayOutputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.HashMap;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.function.Function;

/// A private set of codecs per provider. The core only sees a versioned service call.
/// All ids (including replies) are local to the service.
public final class Messenger {
    private final EngineHost host;
    private final Capability capability;
    private final Map<Class<?>, Integer> ids = new HashMap<>();
    private final Map<Integer, MessageType<?>> replies = new HashMap<>();
    private final Map<String, Function<BoundedInput, Message>> handlers = new HashMap<>();

    public Messenger(EngineHost host, Capability capability) {
        this.host = host;
        this.capability = capability;
        register(Ack.TYPE);
        register(Failure.TYPE);
    }

    public int maxItemBytes() {
        return host.maxItemBytes();
    }

    public void register(MessageType<?> type) {
        if (ids.putIfAbsent(type.type(), type.id()) != null || replies.putIfAbsent(type.id(), type) != null)
            throw new IllegalArgumentException("Duplicate message " + type.id());
    }

    public <T extends Message> void register(MessageType<T> type, Function<T, Message> handler) {
        register(type);
        handlers.put(Integer.toString(type.id()), in -> {
            try {
                T message = type.reader().read(in);
                if (in.remaining() != 0) throw new IOException("Unexpected trailing bytes");
                return handler.apply(message);
            } catch (IOException e) {
                throw new UncheckedIOException(e);
            }
        });
    }

    public byte[] handle(MemberService.Request request) {
        var handler = handlers.get(request.operation());
        if (handler == null) throw new IllegalArgumentException("Unknown service operation");
        var reply = handler.apply(new BoundedInput(request.payload()));
        try {
            return encode(reply, true);
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    private byte[] encode(Message message, boolean reply) throws IOException {
        var bytes = new ByteArrayOutputStream();
        try (var out = new DataOutputStream(bytes)) {
            if (reply) out.writeInt(ids.get(message.getClass()));
            message.write(out);
        }
        if (bytes.size() > maxItemBytes())
            throw new MessageTooLarge("Service message exceeds " + maxItemBytes() + " bytes");
        return bytes.toByteArray();
    }

    private Message decode(byte[] bytes) {
        var in = new BoundedInput(bytes);
        try {
            var type = replies.get(in.readInt());
            if (type == null) throw new IOException("Unknown response");
            return type.reader().read(in);
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    public CompletableFuture<Message> request(Member member, Message message) {
        return request(new Target(member.uuid(), host.membership().generation(member.uuid()), capability), message);
    }

    public boolean eligible(Target target, Set<Capability> requirements) {
        return host.directory().eligible(target, requirements);
    }

    private CompletableFuture<Message> request(Target target, Message message) {
        try {
            return host.directory()
                    .request(target, Integer.toString(ids.get(message.getClass())), encode(message, false))
                    .thenApply(this::decode);
        } catch (IOException e) {
            return CompletableFuture.failedFuture(e);
        }
    }

    public Message call(Member member, Message message) throws IOException {
        return call(member, message, capability);
    }

    public Message call(Member member, Message message, Capability endpoint) throws IOException {
        return call(new Target(member.uuid(), host.membership().generation(member.uuid()), endpoint), message);
    }

    public Message call(Target target, Message message) throws IOException {
        try {
            Message result = host.scheduler().await(request(target, message));
            if (result instanceof Failure failure) throw new IOException(failure.message());
            return result;
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IOException(e);
        } catch (ExecutionException e) {
            if (e.getCause() instanceof IOException io) throw io;
            throw new IOException(e.getCause());
        }
    }

    public void send(Member member, Message message) {
        request(member, message);
    }
}

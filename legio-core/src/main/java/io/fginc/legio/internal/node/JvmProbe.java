package io.fginc.legio.internal.node;

import io.fginc.legio.JvmInfo;
import io.fginc.legio.api.LegioException;
import io.fginc.legio.internal.cluster.MemberRecord;
import io.fginc.legio.internal.cluster.MemberState;
import io.fginc.legio.internal.cluster.Membership;
import io.fginc.legio.internal.net.Failure;
import io.fginc.legio.internal.net.Messenger;
import io.fginc.legio.spi.Message;
import io.fginc.legio.spi.MessageType;
import java.io.DataOutput;
import java.io.IOException;
import java.time.Duration;
import java.util.Optional;
import java.util.ServiceLoader;
import java.util.concurrent.CompletableFuture;

/// One directed, read-only RPC. The caller never supplies a network address.
/// No timer or collection work until someone requests a sample.
final class JvmProbe {
    private record Query(String uuid, long generation) implements Message {
        static final MessageType<Query> TYPE =
                new MessageType<>(20, Query.class, in -> new Query(in.readUTF(), in.readLong()));

        @Override
        public void write(DataOutput out) throws IOException {
            out.writeUTF(uuid);
            out.writeLong(generation);
        }
    }

    private record Report(JvmInfo info) implements Message {
        static final MessageType<Report> TYPE = new MessageType<>(
                21,
                Report.class,
                in -> new Report(new JvmInfo(
                        in.readUTF(),
                        in.readLong(),
                        in.readLong(),
                        in.readUTF(),
                        in.readLong(),
                        in.readInt(),
                        in.readLong(),
                        in.readLong(),
                        in.readLong(),
                        in.readInt(),
                        in.readLong(),
                        in.readLong())));

        @Override
        public void write(DataOutput out) throws IOException {
            out.writeUTF(info.uuid());
            out.writeLong(info.generation());
            out.writeLong(info.sampledAt());
            out.writeUTF(info.javaVersion());
            out.writeLong(info.uptimeMs());
            out.writeInt(info.cpuPercent());
            out.writeLong(info.heapUsed());
            out.writeLong(info.heapMax());
            out.writeLong(info.directBytes());
            out.writeInt(info.threads());
            out.writeLong(info.collections());
            out.writeLong(info.collectionMs());
        }
    }

    private final Membership membership;
    private final Messenger messenger;
    private JvmInfo.Sampler sampler;

    JvmProbe(Membership membership, Messenger messenger) {
        this.membership = membership;
        this.messenger = messenger;
        messenger.register(Report.TYPE);
        messenger.register(Query.TYPE, q -> {
            if (!membership.self().uuid().equals(q.uuid()) || current(q) == null) return new Failure("Stale JVM probe");
            return Provider.FACTORY.isEmpty() ? new Failure(UNAVAILABLE) : new Report(local(q));
        });
    }

    private MemberRecord current(Query query) {
        if (!membership.joined()) return null;
        return membership.records().stream()
                .filter(r -> r.uuid().equals(query.uuid())
                        && r.generation() == query.generation()
                        && r.state() == MemberState.ALIVE)
                .findFirst()
                .orElse(null);
    }

    CompletableFuture<JvmInfo> read(String uuid, long generation) {
        var query = new Query(uuid, generation);
        var target = current(query);
        if (target == null) return CompletableFuture.failedFuture(new LegioException("Unknown or stale member"));
        if (membership.self().uuid().equals(uuid)) {
            if (Provider.FACTORY.isEmpty()) return CompletableFuture.failedFuture(new LegioException(UNAVAILABLE));
            return CompletableFuture.completedFuture(local(query));
        }
        return messenger
                .request(target.member().address(), query, Duration.ofSeconds(1))
                .thenApply(answer -> {
                    if (answer instanceof Failure(String message) && UNAVAILABLE.equals(message))
                        throw new LegioException(UNAVAILABLE);
                    if (!(answer instanceof Report(JvmInfo info))
                            || !info.uuid().equals(uuid)
                            || info.generation() != generation
                            || current(query) == null) throw new LegioException("Member JVM unavailable");
                    return info;
                });
    }

    private static final String UNAVAILABLE = "JVM sampling requires io.fginc.legio:legio-metrics on the target member";

    private static final class Provider {
        static final Optional<ServiceLoader.Provider<JvmInfo.Sampler>> FACTORY =
                ServiceLoader.load(JvmInfo.Sampler.class, JvmInfo.class.getClassLoader()).stream()
                        .findFirst();
    }

    private synchronized JvmInfo local(Query query) {
        if (sampler == null) sampler = Provider.FACTORY.orElseThrow().get();
        return sampler.sample(query.uuid(), query.generation());
    }
}

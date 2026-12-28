package io.fginc.legio.internal.node;

import io.fginc.legio.TcpLinkStats;
import io.fginc.legio.api.LegioException;
import io.fginc.legio.internal.cluster.MemberRecord;
import io.fginc.legio.internal.cluster.MemberState;
import io.fginc.legio.internal.cluster.Membership;
import io.fginc.legio.internal.net.Failure;
import io.fginc.legio.internal.net.Messenger;
import io.fginc.legio.internal.net.TcpTransport;
import io.fginc.legio.spi.Message;
import io.fginc.legio.spi.MessageType;
import io.fginc.legio.spi.Transport;
import java.io.DataOutput;
import java.io.IOException;
import java.time.Duration;
import java.util.concurrent.CompletableFuture;

/// Read existing counters at the origin. Both endpoints must still be the same members.
final class LinkProbe {
    private record Query(String source, long fromGeneration, String target, long toGeneration) implements Message {
        static final MessageType<Query> TYPE = new MessageType<>(
                26, Query.class, in -> new Query(in.readUTF(), in.readLong(), in.readUTF(), in.readLong()));

        @Override
        public void write(DataOutput out) throws IOException {
            out.writeUTF(source);
            out.writeLong(fromGeneration);
            out.writeUTF(target);
            out.writeLong(toGeneration);
        }
    }

    private record Report(TcpLinkStats stats) implements Message {
        static final MessageType<Report> TYPE = new MessageType<>(
                27,
                Report.class,
                in -> new Report(new TcpLinkStats(
                        in.readLong(),
                        in.readLong(),
                        in.readLong(),
                        in.readLong(),
                        in.readLong(),
                        in.readLong(),
                        in.readLong())));

        @Override
        public void write(DataOutput out) throws IOException {
            out.writeLong(stats.connection());
            out.writeLong(stats.sampledNanos());
            out.writeLong(stats.requests());
            out.writeLong(stats.sentBytes());
            out.writeLong(stats.receivedBytes());
            out.writeLong(stats.elapsedNanos());
            out.writeLong(stats.ageMillis());
        }
    }

    private final Membership membership;
    private final Messenger messenger;
    private final Transport transport;

    LinkProbe(Membership membership, Messenger messenger, Transport transport) {
        this.membership = membership;
        this.messenger = messenger;
        this.transport = transport;
        messenger.register(Report.TYPE);
        messenger.register(Query.TYPE, this::local);
    }

    private MemberRecord current(String id, long generation) {
        if (!membership.joined()) return null;
        return membership.records().stream()
                .filter(r -> r.uuid().equals(id) && r.generation() == generation && r.state() == MemberState.ALIVE)
                .findFirst()
                .orElse(null);
    }

    private Message local(Query q) {
        var peer = current(q.target, q.toGeneration);
        if (!(transport instanceof TcpTransport tcp)
                || !membership.self().uuid().equals(q.source)
                || q.source.equals(q.target)
                || current(q.source, q.fromGeneration) == null
                || peer == null) return new Failure("TCP link unavailable");
        return new Report(tcp.linkStats(peer.member().address()));
    }

    CompletableFuture<TcpLinkStats> read(String source, long fromGeneration, String target, long toGeneration) {
        var origin = current(source, fromGeneration);
        if (origin == null || source.equals(target) || current(target, toGeneration) == null)
            return CompletableFuture.failedFuture(new LegioException("Unknown or stale link"));
        var q = new Query(source, fromGeneration, target, toGeneration);
        CompletableFuture<Message> result = membership.self().uuid().equals(source)
                ? CompletableFuture.completedFuture(local(q))
                : messenger.request(origin.member().address(), q, Duration.ofSeconds(1));
        return result.thenApply(answer -> {
            if (!(answer instanceof Report report)
                    || current(source, fromGeneration) == null
                    || current(target, toGeneration) == null) throw new LegioException("TCP link unavailable");
            return report.stats;
        });
    }
}

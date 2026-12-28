package io.fginc.legio.internal.node;

import io.fginc.legio.MapTraffic;
import io.fginc.legio.MapTraffic.Histogram;
import io.fginc.legio.api.LegioException;
import io.fginc.legio.internal.cluster.MemberRecord;
import io.fginc.legio.internal.cluster.MemberState;
import io.fginc.legio.internal.cluster.Membership;
import io.fginc.legio.internal.net.Failure;
import io.fginc.legio.internal.net.Messenger;
import io.fginc.legio.spi.Message;
import io.fginc.legio.spi.MessageType;
import java.io.DataInput;
import java.io.DataOutput;
import java.io.IOException;
import java.time.Duration;
import java.util.HashMap;
import java.util.concurrent.CompletableFuture;

/// Member-to-member measurements. One bounded read per member generation, no advertised URLs.
final class TrafficProbe {
    private record Query(String uuid, long generation) implements Message {
        static final MessageType<Query> TYPE =
                new MessageType<>(22, Query.class, in -> new Query(in.readUTF(), in.readLong()));

        @Override
        public void write(DataOutput out) throws IOException {
            out.writeUTF(uuid);
            out.writeLong(generation);
        }
    }

    private record Report(MapTraffic traffic) implements Message {
        static final MessageType<Report> TYPE = new MessageType<>(
                23,
                Report.class,
                in -> new Report(new MapTraffic(
                        in.readUTF(),
                        in.readLong(),
                        in.readLong(),
                        histogram(in),
                        histogram(in),
                        histogram(in),
                        histogram(in))));

        private static Histogram histogram(DataInput in) throws IOException {
            long errors = in.readLong();
            int size = in.readUnsignedShort();
            if (errors < 0 || errors > Integer.MAX_VALUE * 30L || size > TrafficMeter.BINS)
                throw new IOException("Invalid traffic counters");
            var bins = new HashMap<Integer, Long>();
            for (int i = 0; i < size; i++) {
                int bin = in.readUnsignedShort();
                long count = in.readLong();
                if (bin >= TrafficMeter.BINS
                        || count <= 0
                        || count > Integer.MAX_VALUE * 30L
                        || bins.put(bin, count) != null) throw new IOException("Invalid latency histogram");
            }
            return new Histogram(errors, bins);
        }

        @Override
        public void write(DataOutput out) throws IOException {
            out.writeUTF(traffic.uuid());
            out.writeLong(traffic.generation());
            out.writeLong(traffic.sampledAt());
            write(out, traffic.javaReads());
            write(out, traffic.javaWrites());
            write(out, traffic.httpReads());
            write(out, traffic.httpWrites());
        }

        private static void write(DataOutput out, Histogram histogram) throws IOException {
            out.writeLong(histogram.errors());
            out.writeShort(histogram.bins().size());
            for (var entry : histogram.bins().entrySet()) {
                out.writeShort(entry.getKey());
                out.writeLong(entry.getValue());
            }
        }
    }

    final TrafficMeter meter = new TrafficMeter(System::nanoTime);
    private final Membership membership;
    private final Messenger messenger;
    private MapTraffic cached;
    private long sampled;

    TrafficProbe(Membership membership, Messenger messenger) {
        this.membership = membership;
        this.messenger = messenger;
        messenger.register(Report.TYPE);
        messenger.register(Query.TYPE, q -> {
            if (!membership.self().uuid().equals(q.uuid()) || current(q) == null)
                return new Failure("Stale traffic probe");
            return new Report(local(q));
        });
    }

    private synchronized MapTraffic local(Query query) {
        long now = System.nanoTime();
        if (cached == null || cached.generation() != query.generation() || now - sampled >= 1_000_000_000L) {
            cached = meter.sample(query.uuid(), query.generation());
            sampled = now;
        }
        return cached;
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

    CompletableFuture<MapTraffic> read(String uuid, long generation) {
        var query = new Query(uuid, generation);
        var target = current(query);
        if (target == null) return CompletableFuture.failedFuture(new LegioException("Unknown or stale member"));
        if (membership.self().uuid().equals(uuid)) return CompletableFuture.completedFuture(local(query));
        return messenger
                .request(target.member().address(), query, Duration.ofSeconds(1))
                .thenApply(answer -> {
                    if (!(answer instanceof Report(MapTraffic traffic))
                            || !traffic.uuid().equals(uuid)
                            || traffic.generation() != generation
                            || current(query) == null) throw new LegioException("Member map traffic unavailable");
                    return traffic;
                });
    }
}

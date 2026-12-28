package io.fginc.legio.internal.node;

import io.fginc.legio.KeyActivity;
import io.fginc.legio.Member;
import io.fginc.legio.internal.cluster.Membership;
import io.fginc.legio.internal.data.KeyMeter;
import io.fginc.legio.internal.net.Failure;
import io.fginc.legio.internal.net.Messenger;
import io.fginc.legio.internal.net.Wire;
import io.fginc.legio.internal.partition.PartitionService;
import io.fginc.legio.spi.Message;
import io.fginc.legio.spi.MessageType;
import java.io.DataOutput;
import java.io.IOException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Objects;
import java.util.concurrent.CompletableFuture;
import java.util.function.Predicate;

/// A bounded round on the actual replica set. Observing a key never gets its value,
/// triggers a loader, changes access time, or subscribes to unrelated map events.
final class KeyProbe {
    private record Query(String uuid, long generation, String map, byte[] key) implements Message {
        static final MessageType<Query> TYPE = new MessageType<>(
                28, Query.class, in -> new Query(in.readUTF(), in.readLong(), in.readUTF(), Wire.readBytes(in)));

        @Override
        public void write(DataOutput out) throws IOException {
            out.writeUTF(uuid);
            out.writeLong(generation);
            out.writeUTF(map);
            Wire.writeBytes(out, key);
        }
    }

    private record Report(KeyActivity.Sample sample) implements Message {
        static final MessageType<Report> TYPE = new MessageType<>(
                29,
                Report.class,
                in -> new Report(new KeyActivity.Sample(
                        in.readUTF(), in.readLong(), in.readLong(), in.readLong(), in.readLong(), in.readLong())));

        @Override
        public void write(DataOutput out) throws IOException {
            out.writeUTF(sample.uuid());
            out.writeLong(sample.generation());
            out.writeLong(sample.series());
            out.writeLong(sample.reads());
            out.writeLong(sample.writes());
            out.writeLong(sample.backups());
        }
    }

    private final Membership membership;
    private final Messenger messenger;
    private final PartitionService partitions;
    private final KeyMeter meter;
    private final Predicate<String> encrypted;

    KeyProbe(
            Membership membership,
            Messenger messenger,
            PartitionService partitions,
            KeyMeter meter,
            Predicate<String> encrypted) {
        this.membership = membership;
        this.messenger = messenger;
        this.partitions = partitions;
        this.meter = meter;
        this.encrypted = encrypted;
        messenger.register(Report.TYPE);
        messenger.register(Query.TYPE, this::local);
    }

    private boolean valid(String map, byte[] key) {
        return map.length() <= 256
                && !map.isBlank()
                && !map.startsWith("__legio")
                && key != null
                && key.length > 0
                && key.length <= 4096
                && !encrypted.test(map);
    }

    private Message local(Query q) {
        if (valid(q.map, q.key)
                && membership.joined()
                && membership.self().uuid().equals(q.uuid)
                && membership.generation(q.uuid) == q.generation
                && partitions.table().replicas(partitions.partitionOf(q.key)).contains(membership.self())) {
            var sample = meter.sample(q.uuid, q.generation, q.map, q.key);
            if (sample != null) return new Report(sample);
        }
        return new Failure("Key activity unavailable");
    }

    CompletableFuture<KeyActivity> read(String map, byte[] key) {
        if (!valid(map, key)) throw new IllegalArgumentException("Invalid or encrypted map or key");
        int p = partitions.partitionOf(key);
        var replicas = partitions.table().replicas(p);
        var ids = replicas.stream().map(Member::uuid).toList();
        var pending = new ArrayList<CompletableFuture<KeyActivity.Sample>>();
        for (Member m : replicas.stream().limit(8).toList()) {
            Query q = new Query(m.uuid(), membership.generation(m.uuid()), map, key);
            CompletableFuture<Message> result =
                    m.uuid().equals(membership.self().uuid())
                            ? CompletableFuture.completedFuture(local(q))
                            : messenger.request(m.address(), q, Duration.ofSeconds(1));
            pending.add(result.handle((answer, error) -> answer instanceof Report r
                            && q.uuid.equals(r.sample.uuid())
                            && q.generation == r.sample.generation()
                            && membership.generation(q.uuid) == q.generation
                    ? r.sample
                    : null));
        }
        return CompletableFuture.allOf(pending.toArray(CompletableFuture[]::new))
                .thenApply(_ -> {
                    if (!partitions.table().replicas(p).equals(replicas))
                        throw new IllegalStateException("Placement changed");
                    return new KeyActivity(
                            p,
                            ids,
                            pending.stream()
                                    .map(CompletableFuture::join)
                                    .filter(Objects::nonNull)
                                    .toList());
                });
    }
}

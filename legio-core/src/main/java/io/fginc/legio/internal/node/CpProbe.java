package io.fginc.legio.internal.node;

import io.fginc.legio.CpGroupInfo;
import io.fginc.legio.CpSnapshot;
import io.fginc.legio.CpSnapshot.Contact;
import io.fginc.legio.CpSnapshot.Group;
import io.fginc.legio.CpSnapshot.HeldLock;
import io.fginc.legio.CpSnapshot.Sample;
import io.fginc.legio.engine.Consensus;
import io.fginc.legio.internal.cluster.CpAttribute;
import io.fginc.legio.internal.cluster.MemberRecord;
import io.fginc.legio.internal.cluster.MemberState;
import io.fginc.legio.internal.cluster.Membership;
import io.fginc.legio.internal.net.Failure;
import io.fginc.legio.internal.net.Messenger;
import io.fginc.legio.internal.net.Wire;
import io.fginc.legio.spi.BoundedInput;
import io.fginc.legio.spi.Message;
import io.fginc.legio.spi.MessageType;
import java.io.DataInput;
import java.io.DataOutput;
import java.io.IOException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.CompletableFuture;

/// CP members advertise their capability in membership, even to an observer without a Raft service.
/// Use only the cluster transport and pin each observation to a single incarnation.
final class CpProbe {
    private static final int LIMIT = 32;
    private final Membership membership;
    private final Messenger messenger;
    private final Consensus raft;

    private record Query(String uuid, long generation) implements Message {
        static final MessageType<Query> TYPE =
                new MessageType<>(24, Query.class, in -> new Query(in.readUTF(), in.readLong()));

        @Override
        public void write(DataOutput out) throws IOException {
            out.writeUTF(uuid);
            out.writeLong(generation);
        }
    }

    private record Report(Sample sample) implements Message {
        static final MessageType<Report> TYPE = new MessageType<>(25, Report.class, Report::read);

        private static Report read(DataInput in) throws IOException {
            String id = in.readUTF();
            long generation = in.readLong();
            int count = BoundedInput.count(in, 50);
            if (count > 32) throw new IOException("Too many CP groups");
            List<Group> groups = new ArrayList<>();
            for (int i = 0; i < count; i++) {
                var info = new CpGroupInfo(
                        in.readUTF(),
                        in.readUTF(),
                        in.readLong(),
                        Wire.readMember(in),
                        Wire.readMembers(in),
                        in.readLong(),
                        in.readLong(),
                        in.readLong());
                int contact = in.readUnsignedByte();
                if (contact >= Contact.values().length) throw new IOException("Invalid majority contact");
                int held = in.readInt();
                int n = BoundedInput.count(in, 10);
                if (n > 100) throw new IOException("Too many lock samples");
                List<HeldLock> locks = new ArrayList<>();
                for (int j = 0; j < n; j++) locks.add(new HeldLock(in.readUTF(), in.readInt(), in.readInt()));
                groups.add(new Group(info, Contact.values()[contact], held, locks));
            }
            return new Report(new Sample(id, generation, groups));
        }

        @Override
        public void write(DataOutput out) throws IOException {
            out.writeUTF(sample.uuid());
            out.writeLong(sample.generation());
            out.writeInt(sample.groups().size());
            for (var group : sample.groups()) {
                var info = group.info();
                out.writeUTF(info.name());
                out.writeUTF(info.role());
                out.writeLong(info.term());
                Wire.writeMember(out, info.leader());
                Wire.writeMembers(out, info.members());
                out.writeLong(info.commitIndex());
                out.writeLong(info.appliedIndex());
                out.writeLong(info.snapshotIndex());
                out.writeByte(group.contact().ordinal());
                out.writeInt(group.held());
                out.writeInt(group.locks().size());
                for (var lock : group.locks()) {
                    out.writeUTF(lock.name());
                    out.writeInt(lock.holds());
                    out.writeInt(lock.waiting());
                }
            }
        }
    }

    CpProbe(Membership membership, Messenger messenger, Consensus raft) {
        this.membership = membership;
        this.messenger = messenger;
        this.raft = raft;
        messenger.register(Report.TYPE);
        messenger.register(Query.TYPE, q -> {
            if (raft == null || !membership.self().uuid().equals(q.uuid()) || !current(q))
                return new Failure("Stale CP probe");
            return new Report(local(q));
        });
    }

    private boolean current(Query query) {
        return membership.joined()
                && membership.records().stream()
                        .anyMatch(r -> r.uuid().equals(query.uuid())
                                && r.generation() == query.generation()
                                && r.state() == MemberState.ALIVE);
    }

    private Sample local(Query query) {
        return new Sample(query.uuid(), query.generation(), raft.observations());
    }

    private CompletableFuture<Sample> read(MemberRecord record) {
        var query = new Query(record.uuid(), record.generation());
        if (membership.self().uuid().equals(query.uuid())) return CompletableFuture.completedFuture(local(query));
        return messenger
                .request(record.member().address(), query, Duration.ofSeconds(1))
                .handle((reply, error) -> reply instanceof Report(Sample sample)
                                && sample.uuid().equals(query.uuid())
                                && sample.generation() == query.generation()
                                && current(query)
                        ? sample
                        : null);
    }

    CompletableFuture<CpSnapshot> observe(boolean includePeers) {
        var candidates = membership.records().stream()
                .filter(r -> (includePeers || membership.self().uuid().equals(r.uuid()))
                        && !r.member().lite()
                        && r.state().counted()
                        && CpAttribute.of(r).isPresent())
                .sorted(Comparator.comparingLong(MemberRecord::generation).thenComparing(MemberRecord::uuid))
                .toList();
        var reads = candidates.stream()
                .filter(r -> r.state() == MemberState.ALIVE)
                .limit(LIMIT)
                .map(this::read)
                .toList();
        return CompletableFuture.allOf(reads.toArray(CompletableFuture[]::new))
                .thenApply(unused -> new CpSnapshot(
                        candidates.size(),
                        reads.stream()
                                .map(CompletableFuture::join)
                                .filter(Objects::nonNull)
                                .toList()));
    }
}

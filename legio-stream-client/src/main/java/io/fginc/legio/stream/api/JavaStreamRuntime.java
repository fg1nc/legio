package io.fginc.legio.stream.api;

import io.fginc.legio.LegioMap;
import io.fginc.legio.LegioNode;
import io.fginc.legio.Member;
import io.fginc.legio.MemberContext;
import io.fginc.legio.TaskContext;
import io.fginc.legio.api.LegioException;
import io.fginc.legio.spi.Clock;
import io.fginc.legio.spi.Serializer;
import java.io.ByteArrayInputStream;
import java.io.InputStream;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;

/**
 * The Java side of streams: decodes a {@link StreamPlan}, lists its source's splits and runs its
 * operators as {@link StreamSubtask}s. It is also the {@link TaskContext} sources and sinks see.
 */
final class JavaStreamRuntime implements StreamRuntime, TaskContext {

    private final LegioNode legio;
    private final Serializer serializer;
    private final Clock clock;

    JavaStreamRuntime(LegioNode legio, Serializer serializer, Clock clock) {
        this.legio = legio;
        this.serializer = serializer;
        this.clock = clock;
    }

    @Override
    public List<Split> splits(byte[] plan) throws Exception {
        StreamPlan decoded = decode(plan);
        List<Split> splits = new ArrayList<>();
        for (StreamSource.Split split : decoded.source().splits(this)) {
            splits.add(new Split(split.id(), List.copyOf(split.preferredMembers()), MemberContext.encodeTask(split)));
        }
        splits.sort(Comparator.comparing(Split::id));
        for (int i = 1; i < splits.size(); i++) {
            if (splits.get(i).id().equals(splits.get(i - 1).id())) {
                throw new IllegalArgumentException(
                        "Two splits with id " + splits.get(i).id());
            }
        }
        if (decoded.seed() != null) StreamRescale.validateSplits(decoded, splits);
        return splits;
    }

    @Override
    public Plan describe(byte[] plan) {
        try {
            StreamPlan decoded = decode(plan);
            return new Plan(decoded.operators().size(), decoded.requirements());
        } catch (Exception e) {
            throw new LegioException("Cannot read the stream's plan: " + e, e);
        }
    }

    @Override
    public Logic open(
            SubtaskId id, byte[] plan, int[] parallelism, List<byte[]> splits, long checkpoint, InputStream state)
            throws Exception {
        StreamPlan decoded = decode(plan);
        if (state == null && decoded.seed() != null) {
            var saved = StreamSavepoint.fromBytes(decoded.seed());
            state = new ByteArrayInputStream(StreamRescale.restore(
                    decoded, id.operator(), id.index(), parallelism[id.operator()], saved.snapshots(id.operator())));
        }
        return new StreamSubtask(this, id, decoded, parallelism, splits, checkpoint, state);
    }

    static byte[] encode(StreamPlan plan) {
        return MemberContext.encodeTask(plan);
    }

    StreamPlan decode(byte[] plan) throws Exception {
        return (StreamPlan) MemberContext.of(legio).decodeTask(plan);
    }

    Serializer serializer() {
        return serializer;
    }

    Clock clock() {
        return clock;
    }

    // --- TaskContext ----------------------------------------------------------------------------

    @Override
    public LegioNode legio() {
        return legio;
    }

    @Override
    public Member member() {
        return legio.localMember();
    }

    @Override
    public <K, V> LegioMap<K, V> map(String name) {
        MemberContext.of(legio).requireReadable(name);
        return legio.memberMap(name);
    }
}

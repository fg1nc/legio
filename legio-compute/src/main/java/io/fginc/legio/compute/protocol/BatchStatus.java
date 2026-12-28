package io.fginc.legio.compute.protocol;

import io.fginc.legio.engine.Codec;
import io.fginc.legio.operations.ComputeWire;
import io.fginc.legio.operations.DetachedBatches.DurableProgress;
import io.fginc.legio.spi.BoundedInput;
import io.fginc.legio.spi.ServiceDirectory;
import io.fginc.legio.spi.ServiceDirectory.Capability;
import io.fginc.legio.spi.ServiceDirectory.Target;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;

/// Progress of the durable batches, asked of the members of the batch service. Any member can ask, even
/// without this service. One answers for what is on disk, each for what it computes. No value nor error text
/// leaves them. Check the rights on a batch before showing it to someone.
public final class BatchStatus {
    public static final Capability SERVICE = new Capability("batch", 1);
    /// Answers with [#encode] for one batch, or for all of them with an empty payload.
    public static final String PROGRESS = "batch-status-v1";
    /// Answers with [#encodeLive].
    public static final String LIVE = "batch-live-v1";

    /// What a member computes and has not saved, or has copied to the output map.
    public record Live(long unsaved, long written) {}

    private BatchStatus() {}

    /// @param id one batch, or null for all
    /// @return the batches whose job is there, in the order of their ids. Fails when no member answers
    public static CompletableFuture<List<DurableProgress>> read(ServiceDirectory directory, String id) {
        var targets = directory.targets(SERVICE);
        if (targets.isEmpty()) return CompletableFuture.completedFuture(List.of());
        byte[] payload = id == null ? new byte[0] : id.getBytes(StandardCharsets.UTF_8);
        var live = new HashMap<String, CompletableFuture<Map<String, Live>>>();
        for (var target : targets) {
            live.put(
                    target.uuid(),
                    directory
                            .request(target, LIVE, new byte[0])
                            .thenApply(BatchStatus::decodeLive)
                            .exceptionally(silent -> null));
        }
        return first(directory, targets, 0, payload)
                .thenCombine(
                        CompletableFuture.allOf(live.values().toArray(CompletableFuture[]::new)),
                        (batches, done) -> batches.stream()
                                .map(batch -> complete(batch, live.get(batch.owner())))
                                .toList());
    }

    private static CompletableFuture<List<DurableProgress>> first(
            ServiceDirectory directory, List<Target> targets, int index, byte[] payload) {
        var answer = directory.request(targets.get(index), PROGRESS, payload).thenApply(BatchStatus::decode);
        return index + 1 == targets.size()
                ? answer
                : answer.exceptionallyCompose(silent -> first(directory, targets, index + 1, payload));
    }

    /// Only the owner knows what is in its memory. Without one, nothing is.
    private static DurableProgress complete(DurableProgress batch, CompletableFuture<Map<String, Live>> owner) {
        var live = new Live(0, batch.written());
        if (batch.owner() != null) {
            var known = owner == null ? null : owner.join();
            live = known == null ? new Live(-1, -1) : known.getOrDefault(batch.id(), live);
        }
        return new DurableProgress(
                batch.id(),
                batch.state(),
                batch.owner(),
                batch.attempt(),
                batch.start(),
                batch.end(),
                batch.saved(),
                live.unsaved(),
                batch.failed(),
                batch.redone(),
                live.written(),
                batch.savedAt(),
                batch.output(),
                batch.protection());
    }

    public static byte[] encode(List<DurableProgress> batches) {
        return Codec.encode(out -> {
            out.writeInt(batches.size());
            for (var batch : batches) Codec.writeString(out, ComputeWire.encode(batch));
        });
    }

    private static List<DurableProgress> decode(byte[] bytes) {
        return Codec.decodeExact(bytes, in -> {
            var batches = new ArrayList<DurableProgress>();
            for (int i = BoundedInput.count(in, 2); i > 0; i--)
                batches.add(ComputeWire.durableProgress(Codec.readString(in)));
            return batches;
        });
    }

    public static byte[] encodeLive(Map<String, Live> batches) {
        return Codec.encode(out -> {
            out.writeInt(batches.size());
            for (var batch : batches.entrySet()) {
                out.writeUTF(batch.getKey());
                out.writeLong(batch.getValue().unsaved());
                out.writeLong(batch.getValue().written());
            }
        });
    }

    private static Map<String, Live> decodeLive(byte[] bytes) {
        return Codec.decodeExact(bytes, in -> {
            var batches = new HashMap<String, Live>();
            for (int i = BoundedInput.count(in, 18); i > 0; i--)
                batches.put(in.readUTF(), new Live(in.readLong(), in.readLong()));
            return batches;
        });
    }
}

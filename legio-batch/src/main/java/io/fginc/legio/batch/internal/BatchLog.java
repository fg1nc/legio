package io.fginc.legio.batch.internal;

import io.fginc.legio.LegioMap;
import io.fginc.legio.LegioNode;
import io.fginc.legio.api.Consistency;
import io.fginc.legio.compute.protocol.DurableJobs.Decision;
import io.fginc.legio.engine.Codec;
import io.fginc.legio.engine.Fields;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.Collection;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.stream.Collectors;

/// What the frozen objects say of the batches that use them: a copy of each decision and of its progress,
/// so that a backup of the maps is enough to restart a batch, and what members allowed to control it asked.
/// The registry alone decides which segments count. The copy may be one decision late, never ahead.
public record BatchLog(LegioMap<String, byte[]> objects) {
    private static final String ACCEPTED = "batch/";
    private static final String PROGRESS = "progress/";
    private static final String ASKED = "asked/";
    private static final String EXECUTION = "execution/";
    private static final String ANNOUNCED = "announced/";

    /// @param store map of the frozen objects
    public static BatchLog of(LegioNode node, String store) {
        return new BatchLog(node.<String, byte[]>memberMap(store).withConsistency(Consistency.QUORUM));
    }

    /// The same, read from the first copy that answers, to show it while a copy is missing. Write nothing
    /// with it.
    static BatchLog shown(LegioNode node, String store) {
        return new BatchLog(node.memberMap(store));
    }

    /// @param root last manifest the registry accepted
    /// @param finished whether every result reached the output map
    /// @param next end of the committed prefix
    /// @param attempts attempts so far
    /// @param failed indices of the prefix whose computation threw
    /// @param redone indices computed again, at most
    /// @param savedAt when the last segment was committed, in epoch milliseconds, or 0
    public record Progress(
            byte[] root, boolean finished, long next, long attempts, long failed, long redone, long savedAt) {}

    public List<String> ids() {
        return objects.keySet().stream()
                .filter(key -> key.startsWith(ACCEPTED))
                .map(key -> key.substring(ACCEPTED.length()))
                .sorted()
                .toList();
    }

    public void accept(String id, String acceptance) {
        objects.set(ACCEPTED + id, acceptance.getBytes(StandardCharsets.UTF_8));
    }

    /// {@return the immutable part of the decision, or null}
    public String acceptance(String id) {
        byte[] bytes = objects.get(ACCEPTED + id);
        return bytes == null ? null : new String(bytes, StandardCharsets.UTF_8);
    }

    public void advance(String id, Progress progress) {
        objects.set(PROGRESS + id, Codec.encode(out -> {
            Fields.writeBytes(out, progress.root());
            out.writeBoolean(progress.finished());
            out.writeLong(progress.next());
            out.writeLong(progress.attempts());
            out.writeLong(progress.failed());
            out.writeLong(progress.redone());
            out.writeLong(progress.savedAt());
        }));
    }

    /// {@return the progress, or null before the first attempt}
    public Progress progress(String id) {
        return progress(objects.get(PROGRESS + id));
    }

    /// {@return the progress of these batches, without those that have none}
    Map<String, Progress> progress(Collection<String> ids) {
        var found = new HashMap<String, Progress>();
        objects.getAll(ids.stream().map(PROGRESS::concat).collect(Collectors.toSet()))
                .forEach((key, bytes) -> found.put(key.substring(PROGRESS.length()), progress(bytes)));
        return found;
    }

    private static Progress progress(byte[] bytes) {
        return bytes == null
                ? null
                : Codec.decodeExact(
                        bytes,
                        in -> new Progress(
                                Fields.readBytes(in),
                                in.readBoolean(),
                                in.readLong(),
                                in.readLong(),
                                in.readLong(),
                                in.readLong(),
                                in.readLong()));
    }

    public void ask(String id, Decision decision) {
        if (decision == Decision.RUN) objects.delete(ASKED + id);
        else objects.set(ASKED + id, decision.name().getBytes(StandardCharsets.UTF_8));
    }

    public Decision asked(String id) {
        byte[] bytes = objects.get(ASKED + id);
        return bytes == null ? Decision.RUN : Decision.valueOf(new String(bytes, StandardCharsets.UTF_8));
    }

    /// {@return the execution the job of the batch carries, or null before the first job}
    public UUID execution(String id) {
        byte[] bytes = objects.get(EXECUTION + id);
        return bytes == null ? null : UUID.fromString(new String(bytes, StandardCharsets.UTF_8));
    }

    /// Records the execution of the next job of the batch, before that job exists.
    ///
    /// @param former the execution this one replaces, as [#execution(String)] returned it: null when the
    ///     batch has none yet
    /// @param next the execution to record
    /// @return `next`, or the execution another member recorded first in place of `former`
    public UUID execution(String id, UUID former, UUID next) {
        String key = EXECUTION + id;
        boolean recorded = former == null
                ? objects.putIfAbsent(key, bytes(next)) == null
                : objects.replace(key, bytes(former), bytes(next));
        if (recorded) return next;
        UUID winner = execution(id);
        return winner != null ? winner : execution(id, null, next);
    }

    /// Whether the submission of this execution was announced: its job existed. Between
    /// [#execution(String, UUID, UUID)] and that job, another member may put the batch back.
    public boolean announced(String id, UUID execution) {
        return Arrays.equals(objects.get(ANNOUNCED + id), bytes(execution));
    }

    /// Call once the job exists.
    public void announce(String id, UUID execution) {
        objects.set(ANNOUNCED + id, bytes(execution));
    }

    private static byte[] bytes(UUID execution) {
        return execution.toString().getBytes(StandardCharsets.UTF_8);
    }

    /// What was asked goes last: until then, nothing restarts a batch being erased.
    public void erase(String id) {
        objects.delete(PROGRESS + id);
        objects.delete(EXECUTION + id);
        objects.delete(ANNOUNCED + id);
        objects.delete(ACCEPTED + id);
        objects.delete(ASKED + id);
    }
}

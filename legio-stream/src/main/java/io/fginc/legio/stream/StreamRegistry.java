package io.fginc.legio.stream;

import io.fginc.legio.api.LegioException;
import io.fginc.legio.coordination.Mandates;
import io.fginc.legio.coordination.Mandates.Entry;
import io.fginc.legio.engine.Codec;
import io.fginc.legio.engine.EngineHost;
import io.fginc.legio.engine.Fields;
import io.fginc.legio.spi.Serializer;
import io.fginc.legio.stream.api.SubtaskId;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.Arrays;
import java.util.HexFormat;
import java.util.List;

/// One linearizable decision for ownership, deployment and checkpoint progress. Publishing
/// the completion of a barrier and handing the job to another coordinator cannot both win
/// against the same revision. The large immutable payloads stay on the storage members.
final class StreamRegistry {
    private final Mandates mandates;
    private final String self;
    private final EngineHost.Maps maps;
    private final Serializer format;

    StreamRegistry(EngineHost.Registry registry, String self, EngineHost.Maps maps, Serializer format) {
        this.self = self;
        this.maps = maps;
        this.format = format;
        this.mandates = new Mandates(registry, self);
    }

    private record Progress(byte[] state, String splits, byte[] checkpoint) {
        byte[] encode() {
            return Codec.encode(out -> {
                Fields.writeBytes(out, state);
                out.writeUTF(splits);
                Fields.writeBytes(out, checkpoint);
            });
        }

        static Progress read(Entry entry) {
            return Codec.decode(
                    entry.checkpoint(), in -> new Progress(Fields.readBytes(in), in.readUTF(), Fields.readBytes(in)));
        }
    }

    List<String> ids(boolean activeOnly) {
        return mandates.ids(activeOnly);
    }

    byte[] state(String id) {
        Entry entry = mandates.read(id);
        return entry == null ? null : Progress.read(entry).state;
    }

    byte[] checkpoint(String id) {
        Entry entry = mandates.read(id);
        return entry == null || !entry.active() ? null : Progress.read(entry).checkpoint;
    }

    long lastComplete(String id) {
        Entry entry = mandates.read(id);
        byte[] bytes = entry == null ? null : Progress.read(entry).checkpoint;
        return bytes == null ? Checkpoints.NONE : CheckpointRecord.decode(bytes).lastComplete();
    }

    boolean create(String id, byte[] plan, byte[] state, KeptSplits splits) {
        String planRef = store(StreamService.PLAN_PREFIX + id, plan);
        String splitRef = store(StreamService.SPLITS_PREFIX + id, splits.encode());
        return mandates.create(id, planRef, new Progress(state, splitRef, null).encode()) != null;
    }

    /// A competing checkpoint may have won the CAS. The caller re-reads the state before
    /// retrying, preserving that completion. A changed token always defeats the old writer.
    boolean replaceState(String id, byte[] expected, byte[] next) {
        Entry entry = mandates.read(id);
        if (entry == null || !entry.active()) return false;
        Progress before = Progress.read(entry);
        if (!Arrays.equals(expected, before.state)) return false;
        StreamJobState job = StreamJobState.decode(next);
        if (!entry.owner().equals(self) && job.status() == StreamJobState.Status.CANCELLED) {
            // Cancellation from another worker acquires and ends its mandate in one decision.
            job = job.withOwner(
                    self, Long.toString(Math.incrementExact(entry.mandate())), job.leaseUntil(), job.updated());
            next = job.encode();
        }
        if (!self.equals(job.owner())) return false;
        if (!job.token().equals(Long.toString(entry.mandate()))) {
            if (!job.token().equals(Long.toString(Math.incrementExact(entry.mandate())))) return false;
            byte[] checkpoint = before.checkpoint;
            if (checkpoint != null && job.status().active()) {
                checkpoint = CheckpointRecord.decode(checkpoint)
                        .begunAgain(self, List.of(), job.updated())
                        .encode(id);
            }
            return mandates.claim(
                            entry,
                            new Progress(next, before.splits, checkpoint).encode(),
                            !job.status().active())
                    != null;
        }
        return mandates.publish(
                        entry,
                        new Progress(next, before.splits, before.checkpoint).encode(),
                        !job.status().active())
                != null;
    }

    boolean replaceCheckpoint(String id, byte[] expected, byte[] next) {
        Entry entry = mandates.read(id);
        if (entry == null || !entry.active() || !self.equals(entry.owner())) return false;
        Progress before = Progress.read(entry);
        if (!Arrays.equals(expected, before.checkpoint)) return false;
        StreamJobState job = StreamJobState.decode(before.state);
        CheckpointRecord record = CheckpointRecord.decode(next);
        if (!job.checkpointing()
                || !self.equals(record.owner())
                || record.generation() != job.generation()
                || record.subtasks().size() != job.subtasks()) return false;
        return mandates.publish(entry, new Progress(before.state, before.splits, next).encode(), false) != null;
    }

    /// A delayed completion or stop cannot commit the unvalidated output of an older attempt.
    boolean committed(SubtaskId task, long checkpoint, long process) {
        Entry entry = mandates.read(task.job());
        if (entry == null) return false;
        Progress progress = Progress.read(entry);
        if (progress.checkpoint == null) return false;
        StreamJobState job = StreamJobState.decode(progress.state);
        if (job.generation() != task.generation() || !job.assigned(task.operator(), task.index(), self, process))
            return false;
        CheckpointRecord record = CheckpointRecord.decode(progress.checkpoint);
        return record.completeGeneration() == task.generation()
                && record.generation() == task.generation()
                && record.lastComplete() >= checkpoint;
    }

    boolean accepts(StreamMessages.Deploy deploy) {
        Entry entry = mandates.read(deploy.job());
        if (entry == null
                || !entry.active()
                || !entry.owner().equals(deploy.coordinator().uuid())) return false;
        StreamJobState job = StreamJobState.decode(Progress.read(entry).state);
        return job.generation() == deploy.generation()
                && job.requirements().equals(deploy.requirements())
                && deploy.subtasks().stream()
                        .allMatch(task -> job.assigned(task.operator(), task.index(), self, deploy.process()));
    }

    /// The registry retains terminal decisions. Their immutable payloads can be reclaimed,
    /// including split lists superseded by later deployments.
    void sweep() {
        var ended = new java.util.HashMap<String, Boolean>();
        for (byte[] key : maps.keys(StreamService.JOBS)) {
            String ref = (String) format.fromBytes(key);
            int start = ref.indexOf('/') + 1;
            int end = ref.lastIndexOf('/');
            if (start <= 0 || start >= end) continue;
            String id = ref.substring(start, end);
            if (ended.computeIfAbsent(id, job -> {
                Entry entry = mandates.read(job);
                return entry != null && !entry.active();
            })) maps.delete(StreamService.JOBS, key);
        }
    }

    byte[] plan(String id) {
        Entry entry = mandates.read(id);
        return entry == null ? null : load(StreamService.PLAN_PREFIX + id, entry.plan());
    }

    KeptSplits splits(String id) {
        String ref = Progress.read(mandates.read(id)).splits;
        byte[] bytes = load(StreamService.SPLITS_PREFIX + id, ref);
        if (bytes == null) throw new LegioException("Stream splits unavailable for " + id);
        return KeptSplits.decode(bytes);
    }

    boolean replaceSplits(String id, byte[] expectedState, KeptSplits splits) {
        String ref = store(StreamService.SPLITS_PREFIX + id, splits.encode());
        Entry entry = mandates.read(id);
        if (entry == null || !entry.active() || !entry.owner().equals(self)) return false;
        Progress before = Progress.read(entry);
        if (!Arrays.equals(expectedState, before.state)) return false;
        return mandates.publish(entry, new Progress(before.state, ref, before.checkpoint).encode(), false) != null;
    }

    private String store(String prefix, byte[] bytes) {
        String ref = reference(prefix, bytes);
        maps.set(StreamService.JOBS, format.toBytes(ref), format.toBytes(bytes), true);
        return ref;
    }

    private byte[] load(String prefix, String ref) {
        byte[] stored = maps.get(StreamService.JOBS, format.toBytes(ref));
        if (stored == null) return null;
        byte[] bytes = (byte[]) format.fromBytes(stored);
        return ref.equals(reference(prefix, bytes)) ? bytes : null;
    }

    private static String reference(String prefix, byte[] bytes) {
        try {
            return prefix + "/"
                    + HexFormat.of()
                            .formatHex(MessageDigest.getInstance("SHA-256").digest(bytes));
        } catch (NoSuchAlgorithmException impossible) {
            throw new AssertionError(impossible);
        }
    }
}

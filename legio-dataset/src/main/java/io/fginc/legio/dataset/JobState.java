package io.fginc.legio.dataset;

import io.fginc.legio.engine.Codec;
import io.fginc.legio.engine.Fields;
import java.io.DataInput;
import java.io.DataOutput;
import java.io.IOException;
import java.util.Collections;
import java.util.Map;
import java.util.TreeMap;

/**
 * A job as the cluster keeps it, in the map {@link DatasetService#JOBS}: who coordinates it and the
 * partitions already computed. Its plan is written once, apart ({@link DatasetService#PLANS}), and
 * its result in chunks ({@link ResultStore}): what is rewritten at each round and each renewal of
 * the lease stays small. Whoever coordinates writes it by compare-and-set: a
 * member that lost the job (its lease taken over) cannot overwrite the new coordinator's progress.
 *
 * @param owner      uuid of the coordinating member
 * @param token      identifies one coordinator run, so that a restarted member does not mistake an
 *                   older run of the job for its own
 * @param leaseUntil physical millis after which another member may take the job over, even with
 *                   its owner still in the cluster
 * @param done       stage id → partition → what counts for it; for a stage in {@code adaptations}, unit
 *                   number ({@link Adaptation#units()}) → what counts for it
 * @param error      text of the failure, when {@link Status#FAILED}
 * @param errorBytes the application's exception, serialized by the runtime, or {@code null}
 * @param updated    physical millis of the last write
 * @param adaptations stage id → how the stage runs once the sizes of its shuffles were known; a stage
 *                   absent runs as planned
 * @param submitter  uuid of the member that submitted the job; in a state written before it was
 *                   recorded, the owner of that state
 * @param submitted  physical millis of the submission; 0 in a state written before it was recorded
 * @param metrics stage summaries retained even after dropping result data
 */
public record JobState(
        String owner,
        String token,
        long leaseUntil,
        Status status,
        Map<Integer, Map<Integer, TaskDone>> done,
        String error,
        byte[] errorBytes,
        long updated,
        Map<Integer, Adaptation> adaptations,
        String submitter,
        long submitted,
        Map<Integer, StageMetrics> metrics) {

    /** Where a job is. */
    public enum Status {
        RUNNING,
        SUCCEEDED,
        FAILED
    }

    private static final int VERSION = 2;

    public JobState {
        Map<Integer, Map<Integer, TaskDone>> copy = new TreeMap<>();
        done.forEach((stage, parts) -> copy.put(stage, Collections.unmodifiableMap(new TreeMap<>(parts))));
        done = Collections.unmodifiableMap(copy);
        adaptations = Collections.unmodifiableMap(new TreeMap<>(adaptations));
        metrics = Collections.unmodifiableMap(new TreeMap<>(metrics));
    }

    /** A job just submitted by {@code owner}. */
    static JobState start(String owner, String token, long leaseUntil, long now) {
        return new JobState(
                owner, token, leaseUntil, Status.RUNNING, Map.of(), null, null, now, Map.of(), owner, now, Map.of());
    }

    /** What counts for the partitions of {@code stage}, by partition. */
    public Map<Integer, TaskDone> done(int stage) {
        return done.getOrDefault(stage, Map.of());
    }

    JobState withMetrics(int stage, StageMetrics summary) {
        Map<Integer, StageMetrics> next = new TreeMap<>(metrics);
        next.put(stage, summary);
        return new JobState(
                owner,
                token,
                leaseUntil,
                status,
                done,
                error,
                errorBytes,
                updated,
                adaptations,
                submitter,
                submitted,
                next);
    }

    JobState withOwner(String owner, String token, long leaseUntil, long now) {
        return new JobState(
                owner,
                token,
                leaseUntil,
                status,
                done,
                error,
                errorBytes,
                now,
                adaptations,
                submitter,
                submitted,
                metrics);
    }

    JobState withLease(long leaseUntil, long now) {
        return new JobState(
                owner,
                token,
                leaseUntil,
                status,
                done,
                error,
                errorBytes,
                now,
                adaptations,
                submitter,
                submitted,
                metrics);
    }

    JobState withDone(Map<Integer, Map<Integer, TaskDone>> done, long now) {
        return new JobState(
                owner,
                token,
                leaseUntil,
                status,
                done,
                error,
                errorBytes,
                now,
                adaptations,
                submitter,
                submitted,
                metrics);
    }

    JobState succeeded(long now) {
        return new JobState(
                owner,
                token,
                leaseUntil,
                Status.SUCCEEDED,
                done,
                null,
                null,
                now,
                adaptations,
                submitter,
                submitted,
                metrics);
    }

    JobState failed(String error, byte[] errorBytes, long now) {
        String text = error.length() > 4000 ? error.substring(0, 4000) : error;
        return new JobState(
                owner,
                token,
                leaseUntil,
                Status.FAILED,
                Map.of(),
                text,
                errorBytes,
                now,
                Map.of(),
                submitter,
                submitted,
                metrics);
    }

    /** This state with {@code stage} run as {@code adaptation} from now on. */
    JobState withAdaptation(int stage, Adaptation adaptation, long now) {
        Map<Integer, Adaptation> next = new TreeMap<>(adaptations);
        next.put(stage, adaptation);
        return new JobState(
                owner, token, leaseUntil, status, done, error, errorBytes, now, next, submitter, submitted, metrics);
    }

    /**
     * This finished state without the result parts and side data of its partitions: what stays visible
     * once the submitter has them, until the state is removed.
     */
    JobState withoutResults() {
        Map<Integer, Map<Integer, TaskDone>> kept = new TreeMap<>();
        done.forEach((stage, parts) -> {
            Map<Integer, TaskDone> light = new TreeMap<>();
            parts.forEach((p, t) -> light.put(p, new TaskDone(t.member(), t.attempt(), new long[0], null, null)));
            kept.put(stage, light);
        });
        return new JobState(
                owner,
                token,
                leaseUntil,
                status,
                kept,
                error,
                errorBytes,
                updated,
                adaptations,
                submitter,
                submitted,
                metrics);
    }

    byte[] encode() {
        return Codec.encode(this::write);
    }

    static JobState decode(byte[] bytes) {
        return Codec.decode(bytes, JobState::read);
    }

    private void write(DataOutput out) throws IOException {
        out.writeByte(VERSION);
        out.writeUTF(owner);
        out.writeUTF(token);
        out.writeLong(leaseUntil);
        out.writeByte(status.ordinal());
        out.writeInt(done.size());
        for (Map.Entry<Integer, Map<Integer, TaskDone>> stage : done.entrySet()) {
            out.writeInt(stage.getKey());
            out.writeInt(stage.getValue().size());
            for (Map.Entry<Integer, TaskDone> part : stage.getValue().entrySet()) {
                out.writeInt(part.getKey());
                part.getValue().write(out);
            }
        }
        Codec.writeString(out, error);
        Fields.writeBytes(out, errorBytes);
        out.writeLong(updated);
        out.writeInt(adaptations.size());
        for (Map.Entry<Integer, Adaptation> e : adaptations.entrySet()) {
            out.writeInt(e.getKey());
            e.getValue().write(out);
        }
        out.writeUTF(submitter);
        out.writeLong(submitted);
        StageMetrics.write(out, metrics, status == Status.RUNNING);
    }

    private static JobState read(DataInput in) throws IOException {
        int version = in.readByte();
        if (version != VERSION) {
            throw new IOException("Unknown job state version " + version);
        }
        String owner = in.readUTF();
        String token = in.readUTF();
        long lease = in.readLong();
        Status status = Status.values()[in.readByte()];
        int stages = in.readInt();
        Map<Integer, Map<Integer, TaskDone>> done = new TreeMap<>();
        for (int s = 0; s < stages; s++) {
            int stage = in.readInt();
            int parts = in.readInt();
            Map<Integer, TaskDone> byPartition = new TreeMap<>();
            for (int p = 0; p < parts; p++) {
                byPartition.put(in.readInt(), TaskDone.read(in));
            }
            done.put(stage, byPartition);
        }
        String error = Codec.readString(in);
        byte[] errorBytes = Fields.readBytes(in);
        long updated = in.readLong();
        Map<Integer, Adaptation> adaptations = Fields.appended(in, JobState::readAdaptations, Map.of());
        return new JobState(
                owner,
                token,
                lease,
                status,
                done,
                error,
                errorBytes,
                updated,
                adaptations,
                Fields.appended(in, DataInput::readUTF, owner),
                Fields.appended(in, DataInput::readLong, 0L),
                Fields.appended(in, StageMetrics::read, Map.of()));
    }

    private static Map<Integer, Adaptation> readAdaptations(DataInput in) throws IOException {
        int n = in.readInt();
        Map<Integer, Adaptation> adaptations = new TreeMap<>();
        for (int i = 0; i < n; i++) {
            adaptations.put(in.readInt(), Adaptation.read(in));
        }
        return adaptations;
    }
}

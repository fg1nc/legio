package io.fginc.legio.stream;

import io.fginc.legio.engine.Fields;
import io.fginc.legio.spi.BoundedInput;
import io.fginc.legio.spi.ServiceDirectory.Capability;
import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * What the cluster records of a stream job, in {@value StreamService#JOBS}: who coordinates it and
 * until when, where it is, and where its subtasks run. Its plan is kept apart, under its own key,
 * so that this state stays a few kilobytes: it is written again at every lease renewal.
 *
 * @param owner      uuid of the coordinating member
 * @param token      changes at each claim: two coordinators never write the same state
 * @param leaseUntil physical millis after which another member may take the job over
 * @param generation how many times the subtasks were deployed; a subtask of an earlier one stops
 * @param restarts   restarts after a failure of the application's code, in a row
 * @param requirements the exact capabilities a replacement must have before reading the plan
 * @param parallelism subtasks per operator, fixed at the start
 * @param placement  uuid of the member of each subtask, per operator; empty before the first deployment
 * @param attempts process generation of each participating worker
 * @param assignment split id → index of the subtask of operator 0 that reads it
 * @param checkpointInterval millis between two checkpoints of the job, 0 for none: the setting of
 *     the member that submitted it, whichever member runs or coordinates it later
 * @param checkpointTimeout millis a checkpoint of the job may take
 */
record StreamJobState(
        String name,
        String submitter,
        String owner,
        String token,
        long leaseUntil,
        Status status,
        long submitted,
        long updated,
        String error,
        long generation,
        int restarts,
        Set<Capability> requirements,
        int[] parallelism,
        List<List<String>> placement,
        Map<String, Integer> assignment,
        Map<String, Long> attempts,
        long checkpointInterval,
        long checkpointTimeout) {

    private static final int VERSION = 4;

    /** Where a job is; the names are those of {@code StreamJob.Status}. */
    enum Status {
        STARTING,
        RUNNING,
        RESTARTING,
        FINISHED,
        CANCELLED,
        FAILED;

        boolean active() {
            return this == STARTING || this == RUNNING || this == RESTARTING;
        }
    }

    StreamJobState {
        requirements = Set.copyOf(requirements);
        placement = placement.stream().map(List::copyOf).toList();
        assignment = new LinkedHashMap<>(assignment);
        attempts = java.util.Collections.unmodifiableMap(new LinkedHashMap<>(attempts));
    }

    static StreamJobState start(
            String name,
            String submitter,
            String token,
            long leaseUntil,
            long now,
            Set<Capability> requirements,
            int[] parallelism,
            long checkpointInterval,
            long checkpointTimeout) {
        return new StreamJobState(
                name,
                submitter,
                submitter,
                token,
                leaseUntil,
                Status.STARTING,
                now,
                now,
                null,
                0,
                0,
                requirements,
                parallelism,
                List.of(),
                Map.of(),
                Map.of(),
                checkpointInterval,
                checkpointTimeout);
    }

    StreamJobState withOwner(String owner, String token, long leaseUntil, long now) {
        return new StreamJobState(
                name,
                submitter,
                owner,
                token,
                leaseUntil,
                status,
                submitted,
                now,
                error,
                generation,
                restarts,
                requirements,
                parallelism,
                placement,
                assignment,
                attempts,
                checkpointInterval,
                checkpointTimeout);
    }

    StreamJobState withLease(long leaseUntil, long now) {
        return new StreamJobState(
                name,
                submitter,
                owner,
                token,
                leaseUntil,
                status,
                submitted,
                now,
                error,
                generation,
                restarts,
                requirements,
                parallelism,
                placement,
                assignment,
                attempts,
                checkpointInterval,
                checkpointTimeout);
    }

    StreamJobState withStatus(Status status, String error, long now) {
        return new StreamJobState(
                name,
                submitter,
                owner,
                token,
                leaseUntil,
                status,
                submitted,
                now,
                error,
                generation,
                restarts,
                requirements,
                parallelism,
                placement,
                assignment,
                attempts,
                checkpointInterval,
                checkpointTimeout);
    }

    StreamJobState deployed(
            long generation,
            int restarts,
            List<List<String>> placement,
            Map<String, Integer> assignment,
            Map<String, Long> attempts,
            long now) {
        return new StreamJobState(
                name,
                submitter,
                owner,
                token,
                leaseUntil,
                generation == 1 ? Status.STARTING : Status.RESTARTING,
                submitted,
                now,
                null,
                generation,
                restarts,
                requirements,
                parallelism,
                placement,
                assignment,
                attempts,
                checkpointInterval,
                checkpointTimeout);
    }

    /** A restart can also change the connector set of an otherwise familiar worker. */
    boolean participantsPresent(io.fginc.legio.engine.EngineHost.Membership membership) {
        var workers = membership.workers(requirements);
        return attempts.entrySet().stream()
                .allMatch(attempt -> membership.generation(attempt.getKey()) == attempt.getValue()
                        && workers.stream().anyMatch(m -> m.uuid().equals(attempt.getKey())));
    }

    boolean assigned(int operator, int index, String worker, long process) {
        return operator >= 0
                && operator < placement.size()
                && index >= 0
                && index < placement.get(operator).size()
                && placement.get(operator).get(index).equals(worker)
                && Long.valueOf(process).equals(attempts.get(worker));
    }

    boolean checkpointing() {
        return checkpointInterval > 0;
    }

    /** The number of subtasks over all operators. */
    int subtasks() {
        int n = 0;
        for (int p : parallelism) {
            n += p;
        }
        return n;
    }

    byte[] encode() {
        ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        try (DataOutputStream out = new DataOutputStream(bytes)) {
            out.writeByte(VERSION);
            out.writeUTF(name);
            out.writeUTF(submitter);
            out.writeUTF(owner);
            out.writeUTF(token);
            out.writeLong(leaseUntil);
            out.writeByte(status.ordinal());
            out.writeLong(submitted);
            out.writeLong(updated);
            out.writeBoolean(error != null);
            if (error != null) {
                out.writeUTF(error.length() > 2000 ? error.substring(0, 2000) : error);
            }
            out.writeLong(generation);
            out.writeInt(restarts);
            Fields.writeCapabilities(out, requirements);
            out.writeInt(parallelism.length);
            for (int p : parallelism) {
                out.writeInt(p);
            }
            out.writeInt(placement.size());
            for (List<String> op : placement) {
                out.writeInt(op.size());
                for (String uuid : op) {
                    out.writeUTF(uuid);
                }
            }
            out.writeInt(assignment.size());
            for (Map.Entry<String, Integer> e : assignment.entrySet()) {
                out.writeUTF(e.getKey());
                out.writeInt(e.getValue());
            }
            out.writeInt(attempts.size());
            for (var attempt : attempts.entrySet()) {
                out.writeUTF(attempt.getKey());
                out.writeLong(attempt.getValue());
            }
            out.writeLong(checkpointInterval);
            out.writeLong(checkpointTimeout);
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
        return bytes.toByteArray();
    }

    static StreamJobState decode(byte[] bytes) {
        try (DataInputStream in = new BoundedInput(bytes)) {
            int version = in.readByte();
            if (version != VERSION) {
                throw new IOException("Unknown stream job state version " + version);
            }
            String name = in.readUTF();
            String submitter = in.readUTF();
            String owner = in.readUTF();
            String token = in.readUTF();
            long leaseUntil = in.readLong();
            Status status = Status.values()[in.readByte()];
            long submitted = in.readLong();
            long updated = in.readLong();
            String error = in.readBoolean() ? in.readUTF() : null;
            long generation = in.readLong();
            int restarts = in.readInt();
            var requirements = Fields.readCapabilities(in);
            int[] parallelism = new int[BoundedInput.count(in, 4)];
            for (int i = 0; i < parallelism.length; i++) {
                parallelism[i] = in.readInt();
            }
            int ops = BoundedInput.count(in, 1);
            List<List<String>> placement = new ArrayList<>(ops);
            for (int i = 0; i < ops; i++) {
                int n = BoundedInput.count(in, 1);
                List<String> op = new ArrayList<>(n);
                for (int j = 0; j < n; j++) {
                    op.add(in.readUTF());
                }
                placement.add(op);
            }
            int splits = in.readInt();
            Map<String, Integer> assignment = new LinkedHashMap<>();
            for (int i = 0; i < splits; i++) {
                assignment.put(in.readUTF(), in.readInt());
            }
            int processes = BoundedInput.count(in, 10);
            Map<String, Long> attempts = new LinkedHashMap<>();
            for (int i = 0; i < processes; i++) attempts.put(in.readUTF(), in.readLong());
            long checkpointInterval = in.readLong();
            long checkpointTimeout = in.readLong();
            return new StreamJobState(
                    name,
                    submitter,
                    owner,
                    token,
                    leaseUntil,
                    status,
                    submitted,
                    updated,
                    error,
                    generation,
                    restarts,
                    requirements,
                    parallelism,
                    placement,
                    assignment,
                    attempts,
                    checkpointInterval,
                    checkpointTimeout);
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }
}

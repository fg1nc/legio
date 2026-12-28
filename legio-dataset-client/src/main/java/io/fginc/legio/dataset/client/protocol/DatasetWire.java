package io.fginc.legio.dataset.client.protocol;

import io.fginc.legio.Member;
import io.fginc.legio.dataset.api.BroadcastTooLarge;
import io.fginc.legio.dataset.api.DatasetEngine.JobInfo;
import io.fginc.legio.dataset.api.DatasetEngine.SlowTask;
import io.fginc.legio.dataset.api.DatasetEngine.StageInfo;
import io.fginc.legio.dataset.api.JobPlan;
import io.fginc.legio.dataset.api.JobResult;
import io.fginc.legio.dataset.api.Records;
import io.fginc.legio.engine.Codec;
import io.fginc.legio.engine.Fields;
import io.fginc.legio.engine.TaskFailure;
import io.fginc.legio.spi.BoundedInput;
import java.io.DataInput;
import java.io.DataOutput;
import java.io.IOException;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/// Submission protocol shared by the client and the Dataset service. Plans and task results stay opaque.
public final class DatasetWire {
    private DatasetWire() {}

    public static final String PREFIX = "dataset.client.1.";

    public record Request(String id, JobPlan plan) {}

    public static Request request(byte[] bytes) {
        return Codec.decodeExact(bytes, in -> new Request(in.readUTF(), JobPlan.read(in)));
    }

    public static byte[] success(int limit, Codec.Writer body) {
        return Codec.encode(limit, out -> {
            out.writeBoolean(true);
            body.write(out);
        });
    }

    public static byte[] failure(Throwable error) {
        return Codec.encode(out -> {
            out.writeBoolean(false);
            out.writeUTF(Fields.refusal(error.getMessage()));
            Fields.writeBytes(
                    out,
                    error instanceof TaskFailure task
                            ? task.exception()
                            : error instanceof BroadcastTooLarge large
                                    ? BroadcastTooLarge.encoded(large.resultStarted())
                                    : null);
        });
    }

    public static <T> T reply(byte[] bytes, Codec.Reader<T> reader) {
        return Codec.decodeExact(bytes, in -> {
            if (!in.readBoolean()) throw BroadcastTooLarge.failure(in.readUTF(), Fields.readBytes(in));
            return reader.read(in);
        });
    }

    public static void writeResult(DataOutput out, JobResult result) throws IOException {
        out.writeInt(result.parts().size());
        for (var part : result.parts()) Records.writeRecords(out, part);
        out.writeInt(result.sideData().size());
        for (var bytes : result.sideData()) Fields.writeBytes(out, bytes);
    }

    public static JobResult readResult(DataInput in) throws IOException {
        var parts = list(in, 4, Records::readRecords);
        return new JobResult(parts, list(in, 4, Fields::readBytes));
    }

    private static <T> List<T> list(DataInput in, int min, Codec.Reader<T> read) throws IOException {
        int count = BoundedInput.count(in, min);
        var values = new ArrayList<T>(count);
        for (int i = 0; i < count; i++) values.add(read.read(in));
        return List.copyOf(values);
    }

    public static void writeJobs(DataOutput out, List<JobInfo> jobs) throws IOException {
        out.writeInt(jobs.size());
        for (var job : jobs) {
            out.writeUTF(job.id());
            out.writeUTF(job.submitter());
            out.writeUTF(job.coordinator());
            out.writeUTF(job.status());
            out.writeLong(job.submitted());
            out.writeLong(job.updated());
            Codec.writeString(out, job.error());
            out.writeLong(job.mandate());
            out.writeInt(job.stages().size());
            for (var stage : job.stages()) {
                out.writeInt(stage.id());
                out.writeUTF(stage.description());
                out.writeInt(stage.partitions());
                out.writeInt(stage.tasks());
                out.writeInt(stage.done());
                out.writeInt(stage.doneBy().size());
                for (var entry : stage.doneBy().entrySet()) {
                    Fields.writeMember(out, entry.getKey());
                    out.writeInt(entry.getValue());
                }
                out.writeInt(stage.parents().size());
                for (int parent : stage.parents()) out.writeInt(parent);
                Codec.writeString(out, stage.explanation());
                out.writeLong(stage.durationMicros());
                out.writeLong(stage.shuffleBytes());
                out.writeLong(stage.receivedBytes());
                out.writeLong(stage.retries());
                out.writeInt(stage.slowest().size());
                for (var task : stage.slowest()) {
                    out.writeInt(task.unit());
                    out.writeInt(task.partition());
                    out.writeInt(task.partitionCount());
                    out.writeInt(task.piece());
                    out.writeInt(task.pieces());
                    out.writeLong(task.durationMicros());
                }
            }
        }
    }

    public static List<JobInfo> readJobs(DataInput input) throws IOException {
        return list(input, 37, in -> {
            String id = in.readUTF(), submitter = in.readUTF(), coordinator = in.readUTF(), status = in.readUTF();
            long submitted = in.readLong(), updated = in.readLong();
            String error = Codec.readString(in);
            long mandate = in.readLong();
            return new JobInfo(
                    id,
                    submitter,
                    coordinator,
                    status,
                    submitted,
                    updated,
                    error,
                    list(in, 63, DatasetWire::stage),
                    mandate);
        });
    }

    private static StageInfo stage(DataInput in) throws IOException {
        int id = in.readInt();
        String description = in.readUTF();
        int partitions = in.readInt(), tasks = in.readInt(), done = in.readInt();
        int count = BoundedInput.count(in, 5);
        var members = new LinkedHashMap<Member, Integer>();
        for (int i = 0; i < count; i++) {
            Member member = Fields.readMember(in);
            if (member == null || members.put(member, in.readInt()) != null)
                throw new IOException("Invalid stage worker");
        }
        return new StageInfo(
                id,
                description,
                partitions,
                tasks,
                done,
                Map.copyOf(members),
                list(in, 4, DataInput::readInt),
                Codec.readString(in),
                in.readLong(),
                in.readLong(),
                in.readLong(),
                in.readLong(),
                list(
                        in,
                        28,
                        body -> new SlowTask(
                                body.readInt(),
                                body.readInt(),
                                body.readInt(),
                                body.readInt(),
                                body.readInt(),
                                body.readLong())));
    }
}

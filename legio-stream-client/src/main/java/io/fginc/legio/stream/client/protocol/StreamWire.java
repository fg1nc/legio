package io.fginc.legio.stream.client.protocol;

import io.fginc.legio.api.LegioException;
import io.fginc.legio.engine.Codec;
import io.fginc.legio.engine.Fields;
import io.fginc.legio.spi.BoundedInput;
import io.fginc.legio.spi.ServiceDirectory.Capability;
import io.fginc.legio.stream.api.StreamEngine.JobInfo;
import java.io.DataInput;
import java.io.DataOutput;
import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;

/// Protocol for submitting a stream and reading its retained state.
public final class StreamWire {
    private StreamWire() {}

    public static final String PREFIX = "stream.client.1.";

    public record Start(String id, String name, int parallelism, Set<Capability> required, byte[] plan) {
        public Start {
            if (!id.matches("[0-9a-f]{16}-[A-Za-z0-9._-]{1,253}")
                    || parallelism < 0
                    || plan == null
                    || plan.length == 0) throw new IllegalArgumentException("Invalid stream submission");
            required = Set.copyOf(required);
        }

        public void write(DataOutput out) throws IOException {
            out.writeUTF(id);
            out.writeUTF(name);
            out.writeInt(parallelism);
            Fields.writeCapabilities(out, required);
            Fields.writeBytes(out, plan);
        }

        public static Start read(DataInput in) throws IOException {
            return new Start(
                    in.readUTF(), in.readUTF(), in.readInt(), Fields.readCapabilities(in), Fields.readBytes(in));
        }
    }

    public static byte[] success(int limit, Codec.Writer body) {
        return Codec.encode(limit, out -> {
            out.writeBoolean(true);
            body.write(out);
        });
    }

    public static byte[] failure(String message) {
        return Codec.encode(out -> {
            out.writeBoolean(false);
            out.writeUTF(Fields.refusal(message));
        });
    }

    public static <T> T reply(byte[] bytes, Codec.Reader<T> reader) {
        return Codec.decodeExact(bytes, in -> {
            if (!in.readBoolean()) throw new LegioException(in.readUTF());
            return reader.read(in);
        });
    }

    public static void writeJobs(DataOutput out, List<JobInfo> jobs) throws IOException {
        out.writeInt(jobs.size());
        for (var job : jobs) {
            out.writeUTF(job.id());
            out.writeUTF(job.name());
            out.writeUTF(job.submitter());
            out.writeUTF(job.coordinator());
            out.writeUTF(job.status());
            out.writeLong(job.submitted());
            out.writeLong(job.updated());
            Codec.writeString(out, job.error());
            out.writeLong(job.generation());
            out.writeInt(job.restarts());
            out.writeInt(job.subtasks());
        }
    }

    public static List<JobInfo> readJobs(DataInput in) throws IOException {
        int count = BoundedInput.count(in, 43);
        var jobs = new ArrayList<JobInfo>(count);
        for (int i = 0; i < count; i++)
            jobs.add(new JobInfo(
                    in.readUTF(),
                    in.readUTF(),
                    in.readUTF(),
                    in.readUTF(),
                    in.readUTF(),
                    in.readLong(),
                    in.readLong(),
                    Codec.readString(in),
                    in.readLong(),
                    in.readInt(),
                    in.readInt()));
        return List.copyOf(jobs);
    }
}

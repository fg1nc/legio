package io.fginc.legio.compute.protocol;

import io.fginc.legio.engine.EngineHost;
import io.fginc.legio.spi.BoundedInput;
import io.fginc.legio.spi.Clock;
import io.fginc.legio.spi.ServiceDirectory;
import java.io.ByteArrayOutputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.concurrent.CompletableFuture;

/// Member-local counters for successful packet executions, including individual failures.
/// Never retain functions, user values or exception text.
public final class BatchProgress {
    /// Compute extension used by the optional batch worker.
    public interface Source extends EngineHost.Engine {
        /// Returns this worker's bounded counters.
        BatchProgress batches();
    }

    /// One member's contribution to a batch across all its completed packets.
    public record Sample(String job, long indices, long errors, long executionNanos) {}

    /// Read-only request served by compute workers.
    public static final String OPERATION = "batch-progress-v1";
    private static final int LIMIT = 64;
    private static final long TTL = Duration.ofMinutes(10).toNanos();
    private final Clock clock;
    private final LinkedHashMap<String, Entry> recent = new LinkedHashMap<>();

    private record Entry(long updated, Sample sample) {}

    /// Uses the worker clock, including in deterministic simulations.
    public BatchProgress(Clock clock) {
        this.clock = clock;
    }

    private void expire(long now) {
        while (!recent.isEmpty() && now - recent.firstEntry().getValue().updated >= TTL) recent.pollFirstEntry();
    }

    /// Adds one packet after successful serialization on its worker.
    public synchronized void record(String job, int indices, int errors, long nanos) {
        if (job.isEmpty() || job.length() > 64 || indices <= 0 || errors < 0 || errors > indices || nanos < 0)
            throw new IllegalArgumentException("Invalid batch counters");
        long now = clock.nanos();
        expire(now);
        var previous = recent.remove(job);
        var sample = previous == null ? new Sample(job, 0, 0, 0) : previous.sample;
        if (recent.size() == LIMIT) recent.pollFirstEntry();
        recent.put(
                job,
                new Entry(
                        now,
                        new Sample(
                                job, sample.indices + indices, sample.errors + errors, sample.executionNanos + nanos)));
    }

    /// Encodes the latest 64 batches active in the last ten minutes.
    public synchronized byte[] snapshot() {
        expire(clock.nanos());
        var bytes = new ByteArrayOutputStream();
        try (var out = new DataOutputStream(bytes)) {
            out.writeInt(recent.size());
            for (var entry : recent.reversed().values()) {
                var s = entry.sample;
                out.writeUTF(s.job);
                out.writeLong(s.indices);
                out.writeLong(s.errors);
                out.writeLong(s.executionNanos);
            }
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
        return bytes.toByteArray();
    }

    /// Samples an advertised worker without submitting work.
    public static CompletableFuture<List<Sample>> read(ServiceDirectory directory, ServiceDirectory.Target target) {
        return directory.request(target, OPERATION, new byte[0]).thenApply(bytes -> {
            try (var in = new BoundedInput(bytes)) {
                int count = BoundedInput.count(in, 26);
                if (count > LIMIT) throw new IOException("Too many batches");
                var samples = new ArrayList<Sample>(count);
                for (int i = 0; i < count; i++) {
                    var s = new Sample(in.readUTF(), in.readLong(), in.readLong(), in.readLong());
                    if (s.job.isEmpty()
                            || s.job.length() > 64
                            || s.indices <= 0
                            || s.errors < 0
                            || s.errors > s.indices
                            || s.executionNanos < 0) throw new IOException("Invalid batch sample");
                    samples.add(s);
                }
                if (in.remaining() != 0) throw new IOException("Trailing batch data");
                return List.copyOf(samples);
            } catch (IOException e) {
                throw new UncheckedIOException(e);
            }
        });
    }
}

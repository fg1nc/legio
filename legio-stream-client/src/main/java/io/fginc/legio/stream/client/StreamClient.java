package io.fginc.legio.stream.client;

import io.fginc.legio.LegioNode;
import io.fginc.legio.api.LegioException;
import io.fginc.legio.engine.Codec;
import io.fginc.legio.spi.Clock;
import io.fginc.legio.spi.ServiceDirectory;
import io.fginc.legio.spi.ServiceDirectory.Capability;
import io.fginc.legio.spi.ServiceScheduler;
import io.fginc.legio.stream.api.StreamEngine;
import io.fginc.legio.stream.api.StreamEngine.JobInfo;
import io.fginc.legio.stream.api.Streams;
import io.fginc.legio.stream.client.protocol.StreamWire;
import java.io.DataInput;
import java.time.Duration;
import java.util.List;
import java.util.OptionalLong;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeoutException;

/// Entry point for submitting and following streams from a cluster member without an engine.
public final class StreamClient {
    private StreamClient() {}

    /// Routes each new job to a worker with every connector required by the serialized plan.
    /// A lost reply can mean that the worker has already started the stream. Never retries a start.
    public static Streams connect(LegioNode member) {
        return Streams.connect(member, new Remote(member.serviceDirectory()));
    }

    private record Remote(ServiceDirectory directory) implements StreamEngine.Submission {
        private <T> CompletableFuture<T> request(
                String operation, Set<Capability> required, Codec.Writer body, Codec.Reader<T> reply) {
            var targets = directory.targets(Streams.SERVICE, required);
            if (targets.isEmpty())
                return CompletableFuture.failedFuture(
                        new LegioException("No stream executor available for " + operation + " requiring "
                                + required.stream()
                                        .map(c -> c.name() + "@" + c.version())
                                        .sorted()
                                        .toList()));
            return directory
                    .request(targets.getFirst(), StreamWire.PREFIX + operation, Codec.encode(body))
                    .thenApply(bytes -> StreamWire.reply(bytes, reply));
        }

        @Override
        public CompletableFuture<Void> start(
                String id, String name, byte[] plan, int parallelism, Set<Capability> required) {
            var submission = new StreamWire.Start(id, name, parallelism, required, plan);
            return request("start", required, submission::write, in -> null);
        }

        @Override
        public CompletableFuture<Boolean> cancel(String id) {
            return request("cancel", Set.of(), out -> out.writeUTF(id), DataInput::readBoolean);
        }

        @Override
        public boolean awaitCheckpoint(
                String id, long checkpoint, Duration timeout, ServiceScheduler scheduler, Clock clock) {
            // Include the network round trip in the wait budget, even if callTimeout is longer.
            long start = clock.nanos();
            long remaining = timeout.toNanos();
            try {
                while (remaining > 0) {
                    var last = scheduler.await(checkpoint(id), Duration.ofNanos(remaining));
                    if (last.isEmpty()) throw new IllegalStateException("No checkpoints for stream job " + id);
                    if (last.getAsLong() >= checkpoint) return true;
                    remaining = timeout.toNanos() - (clock.nanos() - start);
                    if (remaining > 0)
                        scheduler.sleep(
                                Duration.ofNanos(Math.min(Duration.ofMillis(100).toNanos(), remaining)));
                    remaining = timeout.toNanos() - (clock.nanos() - start);
                }
                return false;
            } catch (TimeoutException expired) {
                return false;
            } catch (ExecutionException failed) {
                throw new LegioException("Cannot inspect checkpoints for " + id, failed.getCause());
            } catch (InterruptedException interrupted) {
                Thread.currentThread().interrupt();
                throw new LegioException("Interrupted waiting for a checkpoint of " + id, interrupted);
            }
        }

        private CompletableFuture<OptionalLong> checkpoint(String id) {
            return request(
                    "checkpoint",
                    Set.of(),
                    out -> out.writeUTF(id),
                    in -> in.readBoolean() ? OptionalLong.of(in.readLong()) : OptionalLong.empty());
        }

        @Override
        public CompletableFuture<List<JobInfo>> jobs() {
            return request("jobs", Set.of(), out -> {}, StreamWire::readJobs);
        }

        @Override
        public CompletableFuture<JobInfo> job(String id) {
            return request("job", Set.of(), out -> out.writeUTF(id), in -> {
                var jobs = StreamWire.readJobs(in);
                if (jobs.isEmpty()) return null;
                if (jobs.size() != 1 || !jobs.getFirst().id().equals(id))
                    throw new LegioException("Unexpected stream job");
                return jobs.getFirst();
            });
        }
    }
}

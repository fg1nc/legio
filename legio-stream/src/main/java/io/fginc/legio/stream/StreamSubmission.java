package io.fginc.legio.stream;

import io.fginc.legio.engine.Codec;
import io.fginc.legio.spi.MemberService.Request;
import io.fginc.legio.stream.client.protocol.StreamWire;
import java.io.DataInput;
import java.util.List;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeoutException;

final class StreamSubmission {
    private StreamSubmission() {}

    static byte[] handle(StreamService engine, Request request, int maxReplyBytes) {
        String operation = request.operation().substring(StreamWire.PREFIX.length());
        try {
            return switch (operation) {
                case "start" -> {
                    var start = Codec.decodeExact(request.payload(), StreamWire.Start::read);
                    if (!engine.membership().supports(start.required())
                            || !engine.runtime()
                                    .describe(start.plan())
                                    .requirements()
                                    .equals(start.required()))
                        throw new IllegalArgumentException("Missing or inconsistent stream capabilities");
                    var recorded = engine.start(start.id(), start.name(), start.plan(), start.parallelism());
                    engine.scheduler().await(recorded, request.timeout());
                    yield StreamWire.success(maxReplyBytes, out -> {});
                }
                case "jobs" -> {
                    if (request.payload().length != 0) throw new IllegalArgumentException("Unexpected jobs payload");
                    var jobs = engine.jobs();
                    yield StreamWire.success(maxReplyBytes, out -> StreamWire.writeJobs(out, jobs));
                }
                case "job" -> {
                    var job = engine.job(id(request));
                    yield StreamWire.success(
                            maxReplyBytes, out -> StreamWire.writeJobs(out, job == null ? List.of() : List.of(job)));
                }
                case "cancel" -> {
                    boolean cancelled = engine.cancel(id(request));
                    yield StreamWire.success(maxReplyBytes, out -> out.writeBoolean(cancelled));
                }
                case "checkpoint" -> {
                    String id = id(request);
                    boolean enabled = engine.checkpointing(id);
                    yield StreamWire.success(maxReplyBytes, out -> {
                        out.writeBoolean(enabled);
                        if (enabled) out.writeLong(engine.lastCheckpoint(id));
                    });
                }
                default -> throw new IllegalArgumentException("Unknown stream operation");
            };
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            return StreamWire.failure("Stream request interrupted, outcome unknown");
        } catch (TimeoutException timeout) {
            return StreamWire.failure("Stream request timed out, outcome unknown");
        } catch (ExecutionException failed) {
            return StreamWire.failure(failed.getCause().getMessage());
        } catch (RuntimeException rejected) {
            return StreamWire.failure(rejected.getMessage());
        }
    }

    private static String id(Request request) {
        String id = Codec.decodeExact(request.payload(), DataInput::readUTF);
        if (!StreamService.isState(id)) throw new IllegalArgumentException("Invalid stream job id");
        return id;
    }
}

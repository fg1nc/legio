package io.fginc.legio.dataset;

import io.fginc.legio.api.LegioException;
import io.fginc.legio.dataset.client.protocol.DatasetWire;
import io.fginc.legio.engine.Codec;
import io.fginc.legio.spi.MemberService.Request;
import java.io.DataInput;
import java.util.List;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeoutException;

/// Transport admission has already checked the target process, version, maintenance and deadline.
final class DatasetSubmission {
    private DatasetSubmission() {}

    static byte[] handle(DatasetService engine, Request request, int maxReplyBytes) {
        String operation = request.operation().substring(DatasetWire.PREFIX.length());
        try {
            return switch (operation) {
                case "jobs" -> {
                    if (request.payload().length != 0) throw new IllegalArgumentException("Unexpected jobs payload");
                    var jobs = engine.jobs();
                    yield DatasetWire.success(maxReplyBytes, out -> DatasetWire.writeJobs(out, jobs));
                }
                case "job" -> {
                    var job = engine.job(Codec.decodeExact(request.payload(), DataInput::readUTF));
                    yield DatasetWire.success(
                            maxReplyBytes, out -> DatasetWire.writeJobs(out, job == null ? List.of() : List.of(job)));
                }
                case "run", "accept", "observe" -> {
                    var submission = DatasetWire.request(request.payload());
                    String id = submission.id();
                    boolean ordinary = operation.equals("run");
                    if (ordinary
                            ? !id.matches("[0-9a-f]{16}-[A-Za-z0-9._-]{1,253}(~[0-9a-f]{16}-[A-Za-z0-9._-]{1,253})?")
                            : !id.matches("resume[.][A-Za-z0-9._-]{1,128}"))
                        throw new IllegalArgumentException("Invalid Dataset job id");
                    if (operation.equals("accept")) {
                        engine.recovery(id).accept(id, submission.plan());
                        yield DatasetWire.success(maxReplyBytes, out -> {});
                    }
                    var future = ordinary
                            ? engine.run(id, submission.plan(), null)
                            : engine.recovery(id).observeAccepted(id, submission.plan());
                    try {
                        var result = engine.scheduler().await(future, request.timeout());
                        yield DatasetWire.success(maxReplyBytes, out -> DatasetWire.writeResult(out, result));
                    } finally {
                        // Only the observer is detached for a majority-accepted job.
                        future.cancel(true);
                    }
                }
                default -> throw new IllegalArgumentException("Unknown Dataset operation");
            };
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            return DatasetWire.failure(new LegioException("Dataset request interrupted"));
        } catch (TimeoutException timeout) {
            return DatasetWire.failure(new LegioException("Dataset request timed out, outcome unknown"));
        } catch (ExecutionException failed) {
            return DatasetWire.failure(failed.getCause());
        } catch (RuntimeException rejected) {
            return DatasetWire.failure(rejected);
        }
    }
}

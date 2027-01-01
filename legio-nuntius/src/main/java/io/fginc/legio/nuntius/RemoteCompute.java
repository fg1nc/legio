package io.fginc.legio.nuntius;

import static io.fginc.legio.api.protocol.ServiceWire.fields;
import static io.fginc.legio.operations.ComputeWire.encode;

import io.fginc.legio.api.Capabilities;
import io.fginc.legio.api.Compute;
import io.fginc.legio.api.Compute.*;
import io.fginc.legio.api.Schedule;
import io.fginc.legio.api.UnknownOutcomeException;
import io.fginc.legio.api.protocol.ServiceWire;
import io.fginc.legio.operations.ComputeWire;
import io.fginc.legio.operations.DetachedBatches;
import io.fginc.legio.operations.DurableForm;
import io.fginc.legio.operations.DurableSubmissions;
import io.fginc.legio.operations.DurableTasks;
import java.io.IOException;
import java.net.http.HttpRequest.BodyPublisher;
import java.net.http.HttpRequest.BodyPublishers;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.List;
import java.util.Objects;
import java.util.stream.Collectors;

record RemoteCompute(Nuntius client)
        implements Compute,
                DetachedBatches,
                DurableSubmissions,
                DurableTasks,
                io.fginc.legio.operations.BatchOperations,
                io.fginc.legio.operations.StreamingOperations {
    private String call(String operation, String body) throws IOException, InterruptedException {
        return client.portable("compute/" + operation, body);
    }

    @Override
    public Table query(Query plan, String cursor, int limit) throws IOException, InterruptedException {
        return ComputeWire.table(call("query", fields(encode(plan), cursor, limit)));
    }

    @Override
    public Descriptions describe(String map, String contains, String cursor, int limit)
            throws IOException, InterruptedException {
        return ComputeWire.descriptions(call("describe", fields(map, contains, cursor, limit)));
    }

    @Override
    public Change executeOnKey(String map, String key, Processor processor) throws IOException, InterruptedException {
        return ComputeWire.change(call("execute-on-key", fields(map, key, encode(processor))));
    }

    @Override
    public List<Change> executeOnKeys(String map, List<String> keys, Processor processor)
            throws IOException, InterruptedException {
        return call("execute-on-keys", fields(map, fields(keys.toArray()), encode(processor)))
                .lines()
                .map(ComputeWire::change)
                .toList();
    }

    @Override
    public List<Change> executeOnEntries(String map, Processor processor) throws IOException, InterruptedException {
        return call("execute-on-entries", fields(map, encode(processor)))
                .lines()
                .map(ComputeWire::change)
                .toList();
    }

    @Override
    public List<Application> applications() throws IOException, InterruptedException {
        return call("applications", fields())
                .lines()
                .map(ComputeWire::application)
                .toList();
    }

    @Override
    public boolean undeploy(String id) throws IOException, InterruptedException {
        return ServiceWire.flag(
                ComputeWire.read(call("undeploy", fields(id)), 1).get(0));
    }

    @Override
    public List<Answer> execute(Task task, Destination destination) throws IOException, InterruptedException {
        return call("execute", fields(encode(task), encode(destination)))
                .lines()
                .map(ComputeWire::answer)
                .toList();
    }

    @Override
    public boolean submit(String id, Task task) throws IOException, InterruptedException {
        return ServiceWire.flag(ComputeWire.read(call("submit", fields(id, encode(task))), 1)
                .get(0));
    }

    @Override
    public Receipt submitDetached(
            String id, Task task, List<String> readers, List<String> controllers, java.time.Duration retention)
            throws IOException, InterruptedException {
        var request = detachedRequest(id, task, readers, controllers, retention);
        return receipt(id, () -> call("submit-detached", request));
    }

    private static String detachedRequest(
            String id, Task task, List<String> readers, List<String> controllers, java.time.Duration retention) {
        if (retention.getNano() % 1_000_000 != 0) throw new IllegalArgumentException("Expected whole milliseconds");
        return fields(
                Objects.requireNonNull(id),
                encode(task),
                fields(readers.toArray()),
                fields(controllers.toArray()),
                retention.toMillis());
    }

    @Override
    public Receipt submitTask(
            String id, Task task, List<String> readers, List<String> controllers, java.time.Duration retention)
            throws IOException, InterruptedException {
        var request = detachedRequest(id, task, readers, controllers, retention);
        return receipt(id, () -> client.portable("task/submit", request, Capabilities.DURABLE_TASKS));
    }

    private String task(String operation, String id) throws IOException, InterruptedException {
        return client.portable("task/" + operation, fields(Objects.requireNonNull(id)), Capabilities.DURABLE_TASKS);
    }

    @Override
    public Job taskStatus(String id) throws IOException, InterruptedException {
        var value = ComputeWire.read(task("status", id), 1).get(0);
        return value == null ? null : ComputeWire.job(value);
    }

    @Override
    public JobResult readResult(String id) throws IOException, InterruptedException {
        return ComputeWire.jobResult(task("read", id));
    }

    @Override
    public JobResult takeResult(String id) throws IOException, InterruptedException {
        return taskChange("take", id, ComputeWire::jobResult);
    }

    @Override
    public boolean releaseResult(String id) throws IOException, InterruptedException {
        return taskChange(
                "release",
                id,
                value -> ServiceWire.flag(ComputeWire.read(value, 1).get(0)));
    }

    @Override
    public boolean cancelTask(String id) throws IOException, InterruptedException {
        return taskChange(
                "cancel",
                id,
                value -> ServiceWire.flag(ComputeWire.read(value, 1).get(0)));
    }

    private <T> T taskChange(String operation, String id, java.util.function.Function<String, T> decode)
            throws IOException, InterruptedException {
        Objects.requireNonNull(id);
        String message = "Task " + operation + " may have succeeded. Check task status before retrying.";
        try {
            return decode.apply(task(operation, id));
        } catch (HttpStatusException error) {
            if (error.statusCode() != 504) throw error;
            throw new UnknownOutcomeException(message, error);
        } catch (InterruptedException stopped) {
            Thread.currentThread().interrupt();
            throw new UnknownOutcomeException(message, stopped);
        } catch (IOException | IllegalArgumentException | NullPointerException lost) {
            throw new UnknownOutcomeException(message, lost);
        }
    }

    @FunctionalInterface
    private interface Submission {
        String send() throws IOException, InterruptedException;
    }

    /** A lost answer does not say whether the job was accepted. */
    private static Receipt receipt(String id, Submission submission) throws IOException, InterruptedException {
        String message =
                "Unknown outcome for detached job " + id + ". Retry the identical definition with the same ID.";
        try {
            var receipt = ComputeWire.receipt(submission.send());
            if (!id.equals(receipt.id())) throw new IOException("Unexpected receipt ID");
            return receipt;
        } catch (HttpStatusException error) {
            if (error.statusCode() != 504) throw error;
            throw new io.fginc.legio.api.UnknownOutcomeException(message, error);
        } catch (IOException | IllegalArgumentException | NullPointerException | java.time.DateTimeException lost) {
            throw new io.fginc.legio.api.UnknownOutcomeException(message, lost);
        }
    }

    @Override
    public String freezeCode(Path... jars) throws IOException, InterruptedException {
        if (jars.length == 0) throw new IllegalArgumentException("Expected a JAR");
        var bodies = new BodyPublisher[jars.length];
        var sizes = new long[jars.length];
        for (int i = 0; i < jars.length; i++) {
            bodies[i] = BodyPublishers.ofFile(jars[i]);
            sizes[i] = Files.size(jars[i]);
        }
        String route = "code?format=fields&sizes="
                + Arrays.stream(sizes).mapToObj(Long::toString).collect(Collectors.joining(","));
        String reply = client.post("/batches/" + route, "application/octet-stream", BodyPublishers.concat(bodies));
        return Objects.requireNonNull(ComputeWire.read(reply, 1).get(0));
    }

    @Override
    public FrozenMap freezeMap(String map, String name) throws IOException, InterruptedException {
        var options = List.of(new DurableForm.Option("map", map), new DurableForm.Option("name", name));
        return ComputeWire.frozenMap(form("freeze", DurableForm.form(options)));
    }

    @Override
    public Receipt submitDurable(DurableRequest request) throws IOException, InterruptedException {
        if (request.retention().getNano() % 1_000_000 != 0)
            throw new IllegalArgumentException("Expected whole milliseconds");
        return receipt(request.id(), () -> form("submit", DurableForm.encode(request)));
    }

    private String form(String operation, String body) throws IOException, InterruptedException {
        return client.post(
                "/batches/" + operation + "?format=fields",
                "application/x-www-form-urlencoded",
                BodyPublishers.ofString(body));
    }

    @Override
    public boolean schedule(String id, String cron, Task task) throws IOException, InterruptedException {
        return ServiceWire.flag(ComputeWire.read(call("schedule", fields(id, cron, encode(task))), 1)
                .get(0));
    }

    @Override
    public boolean schedule(String id, Schedule when, Task task) throws IOException, InterruptedException {
        String request = fields(id, when.toString(), encode(task));
        return ServiceWire.flag(ComputeWire.read(client.portable("schedule/add", request, Capabilities.SCHEDULE), 1)
                .get(0));
    }

    @Override
    public List<ScheduledRun> runs(String id) throws IOException, InterruptedException {
        return client.portable("schedule/runs", fields(id), Capabilities.SCHEDULE_RUNS)
                .lines()
                .map(ComputeWire::scheduledRun)
                .toList();
    }

    @Override
    public boolean service(String id, Task task) throws IOException, InterruptedException {
        return ServiceWire.flag(ComputeWire.read(call("service", fields(id, encode(task))), 1)
                .get(0));
    }

    @Override
    public List<Job> jobs() throws IOException, InterruptedException {
        return call("jobs", fields()).lines().map(ComputeWire::job).toList();
    }

    @Override
    public DurableProgress durableProgress(String id) throws IOException, InterruptedException {
        String value = ComputeWire.read(call("durable-progress", fields(id)), 1).get(0);
        return value == null ? null : ComputeWire.durableProgress(value);
    }

    @Override
    public BatchView batch(String id) throws IOException, InterruptedException {
        return ComputeWire.batchView(call("batch", fields(id)));
    }

    @Override
    public List<BatchRow> batchPage(String id, String revision, long index, int limit)
            throws IOException, InterruptedException {
        String rows = call("batch-page", fields(id, revision, index, limit));
        return rows.lines().map(ComputeWire::batchRow).toList();
    }

    @Override
    public BatchView controlBatch(String id, String revision, BatchAction action)
            throws IOException, InterruptedException {
        return ComputeWire.batchView(call("batch-control", fields(id, revision, action)));
    }

    @Override
    public Job job(String id) throws IOException, InterruptedException {
        String value = ComputeWire.read(call("job", fields(id)), 1).get(0);
        return value == null ? null : ComputeWire.job(value);
    }

    @Override
    public JobResult result(String id) throws IOException, InterruptedException {
        return ComputeWire.jobResult(call("result", fields(id)));
    }

    @Override
    public boolean cancel(String id) throws IOException, InterruptedException {
        return ServiceWire.flag(ComputeWire.read(call("cancel", fields(id)), 1).get(0));
    }

    @Override
    public boolean removeJob(String id) throws IOException, InterruptedException {
        return ServiceWire.flag(
                ComputeWire.read(call("remove-job", fields(id)), 1).get(0));
    }

    @Override
    public Count count(String map, Action action) throws IOException, InterruptedException {
        return ComputeWire.count(call("count", fields(map, action)));
    }

    @Override
    public String startDataset(String map, Action action) throws IOException, InterruptedException {
        return Objects.requireNonNull(
                ComputeWire.read(call("start-dataset", fields(map, action)), 1).get(0));
    }

    @Override
    public List<Progress> datasets() throws IOException, InterruptedException {
        return call("datasets", fields()).lines().map(ComputeWire::progress).toList();
    }

    @Override
    public Progress dataset(String id) throws IOException, InterruptedException {
        String value = ComputeWire.read(call("dataset", fields(id)), 1).get(0);
        return value == null ? null : ComputeWire.progress(value);
    }

    @Override
    public Outcome outcome(String id) throws IOException, InterruptedException {
        String value = ComputeWire.read(call("outcome", fields(id)), 1).get(0);
        return value == null ? null : ComputeWire.outcome(value);
    }

    @Override
    public boolean cancelDataset(String id) throws IOException, InterruptedException {
        return ServiceWire.flag(
                ComputeWire.read(call("cancel-dataset", fields(id)), 1).get(0));
    }

    @Override
    public Stream startStream(Pipeline plan) throws IOException, InterruptedException {
        return ComputeWire.stream(call("start-stream", fields(encode(plan))));
    }

    @Override
    public List<Stream> streams() throws IOException, InterruptedException {
        return call("streams", fields()).lines().map(ComputeWire::stream).toList();
    }

    @Override
    public Stream stream(String id) throws IOException, InterruptedException {
        String value = ComputeWire.read(call("stream", fields(id)), 1).get(0);
        return value == null ? null : ComputeWire.stream(value);
    }

    @Override
    public void cancelStream(String id) throws IOException, InterruptedException {
        call("cancel-stream", fields(id));
    }
}

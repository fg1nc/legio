package io.fginc.legio.dataset.client;

import io.fginc.legio.LegioNode;
import io.fginc.legio.api.LegioException;
import io.fginc.legio.dataset.api.DatasetEngine;
import io.fginc.legio.dataset.api.DatasetEngine.JobInfo;
import io.fginc.legio.dataset.api.Datasets;
import io.fginc.legio.dataset.api.JobPlan;
import io.fginc.legio.dataset.api.JobResult;
import io.fginc.legio.dataset.api.Record;
import io.fginc.legio.dataset.client.protocol.DatasetWire;
import io.fginc.legio.engine.Codec;
import io.fginc.legio.spi.Connector;
import io.fginc.legio.spi.ServiceDirectory;
import io.fginc.legio.spi.ServiceDirectory.Capability;
import java.util.HashSet;
import java.util.List;
import java.util.ServiceLoader;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.Executor;
import java.util.function.Predicate;

final class RemoteDataset implements DatasetEngine.Submission {
    private final ServiceDirectory directory;
    private final String caller;
    private final Set<Capability> installed;

    RemoteDataset(LegioNode member) {
        directory = member.serviceDirectory();
        caller = member.localMember().uuid();
        var connectors = new HashSet<Capability>();
        for (var connector : ServiceLoader.load(Connector.class, DatasetClient.class.getClassLoader())) {
            if (connector.service().equals(Datasets.SERVICE)) connectors.add(connector.capability());
        }
        installed = Set.copyOf(connectors);
    }

    @Override
    public void requireLocal(Set<Capability> required) {
        for (var c : required) {
            if (installed.contains(c)) continue;
            if (directory.targets(c).stream().noneMatch(t -> t.uuid().equals(caller)))
                throw new LegioException("Dataset planning requires local " + c.name() + "@" + c.version());
        }
    }

    @Override
    public void validate(JobPlan plan) {
        var checked = new HashSet<Set<Capability>>();
        for (var stage : plan.stages()) {
            if (checked.add(stage.requirements())
                    && directory.targets(Datasets.SERVICE, stage.requirements()).isEmpty()) {
                throw new LegioException("No Dataset executor for stage " + stage.id() + " requiring "
                        + stage.requirements().stream()
                                .map(c -> c.name() + "@" + c.version())
                                .sorted()
                                .toList());
            }
        }
    }

    @Override
    public CompletableFuture<Long> count(String map) {
        return new DatasetClient(directory).count(map);
    }

    private <T> CompletableFuture<T> request(String operation, Codec.Writer body, Codec.Reader<T> reply) {
        var targets = directory.targets(Datasets.SERVICE);
        if (targets.isEmpty())
            return CompletableFuture.failedFuture(new LegioException("No Dataset executor available"));
        return directory
                .request(targets.getFirst(), DatasetWire.PREFIX + operation, Codec.encode(body))
                .thenApply(bytes -> DatasetWire.reply(bytes, reply));
    }

    private static Codec.Writer submit(String id, JobPlan plan) {
        return out -> {
            out.writeUTF(id);
            plan.write(out);
        };
    }

    @Override
    public CompletableFuture<JobResult> run(String id, JobPlan plan, Predicate<Record> visitor, Executor caller) {
        validate(plan);
        var reply = request("run", submit(id, plan), DatasetWire::readResult);
        if (visitor == null) return reply;
        // Visit on the caller's scheduler, never on a transport callback.
        return reply.thenApplyAsync(
                result -> {
                    outer:
                    for (var part : result.parts()) {
                        for (var record : part) {
                            if (!visitor.test(record)) break outer;
                        }
                    }
                    return new JobResult(List.of(), result.sideData());
                },
                caller);
    }

    @Override
    public CompletableFuture<Void> accept(String id, JobPlan plan) {
        return request("accept", submit(id, plan), in -> null);
    }

    @Override
    public CompletableFuture<JobResult> observe(String id, JobPlan plan) {
        return request("observe", submit(id, plan), DatasetWire::readResult);
    }

    @Override
    public CompletableFuture<List<JobInfo>> jobs() {
        return request("jobs", out -> {}, DatasetWire::readJobs);
    }

    @Override
    public CompletableFuture<JobInfo> job(String id) {
        return request("job", out -> out.writeUTF(id), in -> {
            var jobs = DatasetWire.readJobs(in);
            if (jobs.isEmpty()) return null;
            if (jobs.size() != 1 || !jobs.getFirst().id().equals(id))
                throw new LegioException("Unexpected Dataset job");
            return jobs.getFirst();
        });
    }
}

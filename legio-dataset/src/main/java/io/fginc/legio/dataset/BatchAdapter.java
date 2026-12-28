package io.fginc.legio.dataset;

import io.fginc.legio.LegioNode;
import io.fginc.legio.api.*;
import io.fginc.legio.dataset.api.Dataset;
import io.fginc.legio.dataset.api.DatasetJob;
import io.fginc.legio.dataset.api.Datasets;
import io.fginc.legio.operations.BatchOperations;
import java.time.Duration;
import java.util.*;
import java.util.concurrent.*;

record BatchAdapter(LegioNode node) implements BatchOperations {
    private static <T> T await(CompletableFuture<T> result) throws InterruptedException {
        try {
            return result.get();
        } catch (InterruptedException stopped) {
            result.cancel(true);
            throw stopped;
        } catch (ExecutionException e) {
            if (e.getCause() instanceof RuntimeException error) throw error;
            throw new LegioException("Computation failed", e.getCause());
        }
    }

    private static Dataset.CountJob run(Datasets datasets, String map, Action action) {
        var values = datasets.fromMap(TextEntries.mapName(map)).values();
        return switch (action) {
            case COUNT -> values.countTracked();
            case DISTINCT -> values.distinct().countTracked();
        };
    }

    public Count count(String map, Action action) throws InterruptedException {
        var task = run(Datasets.on(node), map, action);
        return new Count(task.id(), await(task.result()));
    }

    public String startDataset(String map, Action action) {
        var access = new DatasetJob.Access(Duration.ofMinutes(5), Set.of(), Set.of());
        return run(Datasets.on(node).publishing(access), map, action).id();
    }

    private static Progress progress(DatasetJob v) {
        return new Progress(v.id(), v.actionId(), v.status().name(), v.done(), v.tasks(), v.error());
    }

    public List<Progress> datasets() {
        return Datasets.on(node).jobs().stream().map(BatchAdapter::progress).toList();
    }

    public Progress dataset(String id) {
        return Datasets.on(node).job(id).map(BatchAdapter::progress).orElse(null);
    }

    public Outcome outcome(String id) {
        return Datasets.on(node)
                .outcomePreview(id)
                .map(v -> new Outcome(
                        v.status().name(),
                        Objects.toString(v.result(), null),
                        Objects.toString(v.expiresAt(), null),
                        v.error(),
                        v.outputMap(),
                        v.externalEffectsPossible()))
                .orElse(null);
    }

    public boolean cancelDataset(String id) {
        return Datasets.on(node).cancelJob(id);
    }
}

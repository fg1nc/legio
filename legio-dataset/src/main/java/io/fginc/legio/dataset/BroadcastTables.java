package io.fginc.legio.dataset;

import io.fginc.legio.dataset.api.LookupRecords;
import io.fginc.legio.spi.ServiceScheduler;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.ExecutionException;
import java.util.stream.Collectors;

/**
 * The {@link BroadcastTable}s of this member: one for each shuffle its tasks read whole, made by the first task that
 * needs it while the others wait, and kept until the job ends.
 */
final class BroadcastTables {

    /** Makes a table, on the thread of a task. */
    @FunctionalInterface
    interface Loader {
        BroadcastTable load() throws Exception;
    }

    private record Id(String job, int shuffle) {}

    private final ConcurrentMap<Id, CompletableFuture<BroadcastTable>> tables = new ConcurrentHashMap<>();
    private final ServiceScheduler scheduler;

    BroadcastTables(ServiceScheduler scheduler) {
        this.scheduler = scheduler;
    }

    /**
     * The table of {@code shuffle}, from {@code loader} unless a task has made it. A task whose loader fails throws what
     * it threw; one that waits for it then tries its own.
     */
    LookupRecords open(String job, int shuffle, Loader loader) throws Exception {
        Id id = new Id(job, shuffle);
        while (true) {
            CompletableFuture<BroadcastTable> mine = new CompletableFuture<>();
            CompletableFuture<BroadcastTable> other = tables.putIfAbsent(id, mine);
            if (other == null) {
                try {
                    BroadcastTable table = loader.load();
                    mine.complete(table);
                    return table.open();
                } catch (Exception | Error e) {
                    tables.remove(id, mine);
                    mine.completeExceptionally(e);
                    throw e;
                }
            }
            try {
                return scheduler.await(other).open();
            } catch (ExecutionException e) {
                // The other task failed, maybe because it was cancelled: this one has its own locations to read.
            }
        }
    }

    void release(String job) {
        tables.keySet().removeIf(id -> id.job().equals(job));
    }

    void clear() {
        tables.clear();
    }

    Set<String> jobs() {
        return tables.keySet().stream().map(Id::job).collect(Collectors.toUnmodifiableSet());
    }

    /** Bytes of the tables held now. */
    long bytes() {
        return tables.values().stream()
                .filter(t -> t.isDone() && !t.isCompletedExceptionally())
                .mapToLong(t -> t.join().bytes())
                .sum();
    }
}

package io.fginc.legio.server;

import com.sun.net.httpserver.HttpExchange;
import io.fginc.legio.ClusterInfo;
import io.fginc.legio.LegioNode;
import java.time.Duration;
import java.util.concurrent.CompletableFuture;
import java.util.function.LongSupplier;
import java.util.function.Supplier;

/**
 * The cluster state for the handlers of {@link HttpApi}. Reading it asks every data member, so the
 * pages that poll it, or only show it, add {@code ?shared=true} and get one collection for all of them:
 * the one under way, or the last one while it is at most {@link #MAX_AGE} old. A collection that failed
 * is given to those who waited for it and never kept.
 *
 * <p>Any other request gets a collection of its own, which sees every write made before it: a tool may
 * decide on the answer. Code of this module that decides something asks the node itself.
 *
 * <p>What is shared holds every map: each handler still filters it by the rights of its caller.
 */
final class SharedClusterInfo {

    /** Counted from the start of the collection, and shorter than the period of a page, which then never reads the same one twice. */
    static final Duration MAX_AGE = Duration.ofMillis(1_500);

    /** @param started the {@link System#nanoTime()} at which the members were asked */
    record Collection(long started, CompletableFuture<ClusterInfo> info) {}

    /** @param ageMillis how long ago the members were asked */
    record Reading(ClusterInfo info, long ageMillis) {}

    private final Supplier<CompletableFuture<ClusterInfo>> collect;
    private final LongSupplier nanoTime;
    private Collection last;

    SharedClusterInfo(LegioNode legio) {
        this(legio::clusterInfo, System::nanoTime);
    }

    /** For tests: another source and another clock. */
    SharedClusterInfo(Supplier<CompletableFuture<ClusterInfo>> collect, LongSupplier nanoTime) {
        this.collect = collect;
        this.nanoTime = nanoTime;
    }

    /** Whether the caller accepts the shared collection. */
    static boolean accepted(HttpExchange ex) {
        return "true".equals(Http.queryParameter(ex, "shared"));
    }

    /** The cluster state for this request, shared only if it says so. Fails as the collection does. */
    Reading read(HttpExchange ex) {
        Collection collection = accepted(ex) ? shared() : collect();
        ClusterInfo info = collection.info().join();
        return new Reading(
                info,
                Duration.ofNanos(nanoTime.getAsLong() - collection.started()).toMillis());
    }

    /** The collection under way, whatever its age, else the last one if it is recent, else a new one. */
    synchronized Collection shared() {
        if (last == null || last.info().isDone() && !reusable(last)) last = collect();
        return last;
    }

    private boolean reusable(Collection done) {
        return !done.info().isCompletedExceptionally() && nanoTime.getAsLong() - done.started() <= MAX_AGE.toNanos();
    }

    private Collection collect() {
        return new Collection(nanoTime.getAsLong(), collect.get());
    }
}

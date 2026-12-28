package io.fginc.legio.dataset.api;

import io.fginc.legio.ServiceMaps;

/** Looks at the stored partitions of cached datasets, for tests outside this package. */
public final class DatasetCacheProbe {

    private DatasetCacheProbe() {}

    /** How many partitions of the cached {@code dataset} the cluster of {@code maps} stores now. */
    public static int storedPartitions(ServiceMaps maps, int partitionCount, Dataset<?> dataset) {
        return stored(maps, partitionCount, dataset.plan);
    }

    /** How many partitions of the cached {@code dataset} the cluster of {@code maps} stores now. */
    public static int storedPartitions(ServiceMaps maps, int partitionCount, KeyedDataset<?, ?> dataset) {
        return stored(maps, partitionCount, dataset.plan);
    }

    private static int stored(ServiceMaps maps, int partitionCount, DatasetPlan plan) {
        DatasetPlan.Cached cached = (DatasetPlan.Cached) plan;
        return new DatasetCache(maps, () -> partitionCount, () -> "probe")
                .storedPartitions(cached.id(), plan.partitions());
    }
}

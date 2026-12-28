package io.fginc.legio.dataset.api;

import java.util.List;

/**
 * What a job produced.
 *
 * @param parts    the result stage's records, partition by partition
 * @param sideData what {@link DatasetRuntime#run} returned, one per task that counted (each partition of
 *                 each stage once), in stage then partition order; nulls left out
 */
public record JobResult(List<List<Record>> parts, List<byte[]> sideData) {
    public JobResult {
        parts = List.copyOf(parts);
        sideData = List.copyOf(sideData);
    }
}

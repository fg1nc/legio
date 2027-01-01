package io.fginc.legio.compute;

import io.fginc.legio.*;
import io.fginc.legio.engine.Compute;
import java.util.List;
import java.util.Set;

/// White-box probes for the member tests. Never packaged with the engine.
public final class ComputeAccess {
    private ComputeAccess() {}

    public interface Results extends JobResults {}

    public static void storeResultsWith(ClusterJobs jobs, Results store) {
        ((Jobs) jobs).storeResultsWith(store);
    }

    public static long entriesRead(ClusterJobs jobs) {
        return ((Jobs) jobs).entriesRead();
    }

    /** Registrations the last scan found here, then those that are over. */
    public static List<Integer> size(ClusterJobs jobs) {
        var size = ((Jobs) jobs).size();
        return List.of(size.registered(), size.finished());
    }

    public static void stopListening(ClusterJobs jobs) {
        ((Jobs) jobs).stopListening();
    }

    public static void stopRefreshing(ClusterJobs jobs) {
        ((Jobs) jobs).stopRefreshing();
    }

    public static String digest(JobDefinition definition) {
        return JobEncoding.encode(definition).digest();
    }

    public static Set<String> openLoaders(Applications apps) {
        return ((Deployments) apps).openLoaders();
    }

    public static boolean claimIdly(ClusterJobs jobs, String id) {
        return ((Jobs) jobs).claimIdly(id);
    }

    public static String attemptInProgress(ClusterJobs jobs, String id) {
        return ((Jobs) jobs).attemptInProgress(id);
    }

    /** Tasks that wait for a slot on the member of {@code compute}. */
    public static int waitingTasks(Compute compute) {
        return ((ComputeService) compute).waitingTasks();
    }

    /** The member that pays for the task on this thread, or {@code null} without a slot of {@code compute}. */
    public static String payerOfRunningTask(Compute compute) {
        var service = (ComputeService) compute;
        return service.holdsSlot() ? service.payer() : null;
    }

    public static void forget(ClusterJobs jobs, String id) {
        ((Jobs) jobs).forget(id);
    }
}

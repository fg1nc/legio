package io.fginc.legio;

import io.fginc.legio.compute.ComputeAccess;
import io.fginc.legio.internal.node.Node;

/** Lets the simulation testkit start a {@link LegioNode} around a node it assembled on a simulated machine. */
public final class LegioAccess {

    private LegioAccess() {}

    public static MapQueries queries() {
        return QuerySupport.provider();
    }

    /** Starts {@code node} and returns once it has joined a cluster or formed one. */
    public static LegioNode start(Node node) {
        return LegioNode.start(node);
    }

    /** Records that {@code legio} runs {@code job}, which it does not, as an old copy back after a cut does. */
    public static boolean claimIdly(LegioNode legio, String job) {
        return ComputeAccess.claimIdly(legio.jobs(), job);
    }

    /** The attempt {@code legio} is working on for {@code job}, as {@code attempt@member}; null when there is none. */
    public static String attemptInProgress(LegioNode legio, String job) {
        return ComputeAccess.attemptInProgress(legio.jobs(), job);
    }

    /** Leaves the claim of {@code job} recorded without anything behind it, as an old copy back after a cut does. */
    public static void forget(LegioNode legio, String job) {
        ComputeAccess.forget(legio.jobs(), job);
    }

    /**
     * Runs {@code step} on {@code legio} between the last step of a detached job and the write that
     * publishes its result.
     */
    public static void beforePublishing(LegioNode legio, Runnable step) {
        ComputeAccess.storeResultsWith(legio.jobs(), new ComputeAccess.Results() {
            @Override
            public byte[] publish(String id, String generation, byte[] result) {
                step.run();
                return result;
            }

            @Override
            public byte[] read(String id, String generation, byte[] kept) {
                return kept;
            }
        });
    }
}

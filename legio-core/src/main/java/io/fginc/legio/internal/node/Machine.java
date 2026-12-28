package io.fginc.legio.internal.node;

import io.fginc.legio.internal.store.FileDisk;
import io.fginc.legio.internal.time.Scheduler;
import io.fginc.legio.internal.time.ThreadScheduler;
import io.fginc.legio.spi.StorageDisk;
import java.security.SecureRandom;
import java.util.Objects;
import java.util.random.RandomGenerator;

/**
 * What a node takes from the machine it runs on, besides the clock and the network that
 * {@link io.fginc.legio.LegioConfig} carries: threads, timers and waits ({@link Scheduler}), randomness
 * (member ids, and later gossip targets), and the disk of its persistent maps. A simulation gives
 * each node a scheduler running in virtual time, a seeded random and a disk that can lose what was
 * not synced, so that a seed replays a whole cluster.
 *
 * <p>The node owns the scheduler: it closes it when it stops. Its clock (configured, or the
 * system clock) must read the scheduler's time.
 *
 * @param scheduler runs the node's tasks, timers and waits
 * @param random    the node's only source of randomness
 * @param disk      where the node keeps its persistent maps
 */
public record Machine(Scheduler scheduler, RandomGenerator random, StorageDisk disk) {

    public Machine {
        Objects.requireNonNull(scheduler, "scheduler");
        Objects.requireNonNull(random, "random");
        Objects.requireNonNull(disk, "disk");
    }

    /** A machine with the real file system. */
    public Machine(Scheduler scheduler, RandomGenerator random) {
        this(scheduler, random, FileDisk.INSTANCE);
    }

    /** Real threads and real time, secure randomness. A new scheduler per call: one per node. */
    public static Machine real() {
        return new Machine(new ThreadScheduler(), new SecureRandom());
    }
}

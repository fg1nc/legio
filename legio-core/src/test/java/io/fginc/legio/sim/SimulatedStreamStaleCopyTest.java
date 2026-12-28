package io.fginc.legio.sim;

import static org.junit.jupiter.api.Assertions.assertEquals;

import io.fginc.legio.MemberContext;
import io.fginc.legio.TaskContext;
import io.fginc.legio.internal.data.Maps;
import io.fginc.legio.internal.serial.DefaultSerializer;
import io.fginc.legio.stream.StreamService;
import io.fginc.legio.stream.api.StreamJob;
import io.fginc.legio.stream.api.StreamOptions;
import io.fginc.legio.stream.api.StreamSink;
import io.fginc.legio.stream.api.WatermarkStrategy;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.function.UnaryOperator;
import org.junit.jupiter.api.Test;

/**
 * A member freezes, cut off from the others, while it is the primary of the partition that holds a
 * stream job's state and checkpoint record; the job goes on elsewhere. When it comes back, it is the
 * primary again and serves its outdated copy until the copies are compared: neither its lease check
 * nor the triggering member must take that copy for a change by someone else.
 */
class SimulatedStreamStaleCopyTest {

    private static final UnaryOperator<Simulation.Builder> CHECKPOINTS = b -> b.streamWorkers()
            .nodes(c -> c.option(StreamOptions.CHECKPOINT_INTERVAL, Duration.ofMillis(300))
                    .option(StreamOptions.CHECKPOINT_TIMEOUT, Duration.ofSeconds(5)));

    /** The keys of the job's state and of its checkpoint record, as the engine writes them. */
    private static final DefaultSerializer KEYS = new DefaultSerializer(List.of(), Map.of(), false);

    @Test
    void aPrimaryBackFromAPauseNeitherTakesOverNorStallsTheJob() {
        Seeds.check(CHECKPOINTS, sim -> {
            SimNode a = sim.start();
            SimNode b = sim.start();
            SimNode c = sim.start();
            sim.awaitStreamWorkers(3, a, b, c);
            List<SimNode> nodes = List.of(a, b, c);
            // A job of a whose state another member holds as primary.
            StreamJob job = null;
            SimNode holder = null;
            while (holder == null) {
                StreamJob started = start(a);
                Maps maps = a.node().maps();
                String primary = maps.primary(maps.partitionOf(StreamService.JOBS, KEYS.toBytes(started.id())))
                        .uuid();
                if (primary.equals(a.member().uuid())) {
                    started.cancel();
                    continue;
                }
                job = started;
                holder = nodes.stream()
                        .filter(n -> n.member().uuid().equals(primary))
                        .findFirst()
                        .orElseThrow();
            }
            String id = job.id();
            String owner = a.member().uuid();
            sim.await(
                    "a checkpoint",
                    () -> MemberContext.of(a.memberApi())
                                    .engine(io.fginc.legio.stream.api.StreamEngine.class)
                                    .lastCheckpoint(id)
                            > 0,
                    Duration.ofMinutes(1));

            sim.network().isolate(holder.host());
            holder.pause();
            SimNode other = holder == b ? c : b;
            sim.awaitStreamWorkers(2, a, other);
            long restarted = MemberContext.of(a.memberApi())
                    .engine(io.fginc.legio.stream.api.StreamEngine.class)
                    .lastCheckpoint(id);
            sim.await(
                    "checkpoints without the frozen member",
                    () -> MemberContext.of(a.memberApi())
                                    .engine(io.fginc.legio.stream.api.StreamEngine.class)
                                    .lastCheckpoint(id)
                            > restarted + 2,
                    Duration.ofMinutes(1));
            // Past the lease the frozen member last read.
            sim.runFor(Duration.ofSeconds(15));

            sim.network().heal();
            holder.resume();
            for (int s = 0; s < 20; s++) {
                sim.runFor(Duration.ofSeconds(1));
                assertEquals(
                        owner,
                        MemberContext.of(a.memberApi())
                                .engine(io.fginc.legio.stream.api.StreamEngine.class)
                                .job(id)
                                .coordinator(),
                        "coordinator after " + s + " s");
            }
            long back = MemberContext.of(a.memberApi())
                    .engine(io.fginc.legio.stream.api.StreamEngine.class)
                    .lastCheckpoint(id);
            sim.await(
                    "checkpoints after the return",
                    () -> MemberContext.of(a.memberApi())
                                    .engine(io.fginc.legio.stream.api.StreamEngine.class)
                                    .lastCheckpoint(id)
                            > back + 5,
                    Duration.ofMinutes(1));
            job.cancel();
        });
    }

    private static StreamJob start(SimNode node) {
        return node.streams()
                .from(
                        new SimulatedStreamExactlyOnceTest.CountingSource(3, Integer.MAX_VALUE),
                        WatermarkStrategy.<Long>none())
                .map(x -> x)
                .to(new Discard())
                .start("stale-copy", 3);
    }

    /** A sink that keeps nothing. */
    record Discard() implements StreamSink<Long> {

        @Override
        public Writer<Long> open(int subtask, int parallelism, TaskContext task) {
            return new Writer<>() {
                @Override
                public void write(Long element) {}

                @Override
                public byte[] prepare(long checkpoint) {
                    return new byte[0];
                }

                @Override
                public void commit(long checkpoint, byte[] prepared) {}

                @Override
                public void abort(long checkpoint, byte[] prepared) {}
            };
        }
    }
}

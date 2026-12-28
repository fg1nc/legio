package io.fginc.legio.raft;

import io.fginc.legio.Member;
import io.fginc.legio.cp.CpMaps;
import java.util.Map;
import io.fginc.legio.raft.RaftMessages.AppendRequest;
import io.fginc.legio.sim.Simulation;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Locale;
import java.util.Random;

/**
 * Time the reply of an in-memory follower and the publication of the resulting CP map snapshot.
 * Each NOOP triggers a snapshot, with no network or disk. Run the simulated scheduler only after
 * the reply, so the two wall-clock measurements separate deferred work from the reply path.
 * This measures neither cluster throughput nor the latency of concurrent clients.
 *
 * <p>Run with JDK 25 using the probe shipped with the revision:
 * <pre>
 * PROBE="$PWD/scripts/performance/RaftSnapshotProbe.java"
 * ./gradlew --max-workers=3 :legio-core:testClasses
 * CP=legio-core/build/classes/java/main:legio-core/build/classes/java/test
 * CP="$CP:legio-api/build/classes/java/main:legio-cp/build/classes/java/main:legio-raft/build/classes/java/main"
 * CP="$CP:legio-dataset-client/build/classes/java/main:legio-operations-api/build/classes/java/main"
 * javac -proc:none -cp "$CP" -d build/snapshot-probe "$PROBE"
 * java -Xms512m -Xmx512m -cp "${CP}:build/snapshot-probe" io.fginc.legio.raft.RaftSnapshotProbe
 * </pre>
 */
public final class RaftSnapshotProbe {
    private static final int KEYS = 2048;
    private static final int WARMUP = 10;
    private static final int SAMPLES = 31;
    private static final Peer FOLLOWER = peer("a", 5701);
    private static final Peer LEADER = peer("b", 5702);

    private static Peer peer(String id, int port) {
        return new Peer(id, new Member(id, "127.0.0.1", port, false));
    }

    private static RaftNode follower(Simulation sim) {
        RaftService service = new RaftService(
                3,
                RaftSettings.of(1, Duration.ofSeconds(30)),
                FOLLOWER.member(),
                null,
                null,
                sim.scheduler().group("follower"),
                sim.scheduler().clock(),
                new Random(123),
                RaftStore.memory(FOLLOWER.id()));
        RaftNode node = new RaftNode("g", service, CpMaps::stateMachine, RaftStorage.memory());
        node.boot("boot", List.of(FOLLOWER, LEADER, peer("c", 5703)));
        return node;
    }

    private static List<LogEntry> initialState() {
        List<LogEntry> entries = new ArrayList<>();
        byte[] value = new byte[8192];
        for (int i = 0; i < KEYS; i++) {
            var key = new CpMaps.Key("m", new byte[] {(byte) (i >> 8), (byte) i});
            byte[] command = CpMaps.transaction("put" + i, false, Map.of(), Map.of(),
                    List.of(new CpMaps.Write(key, value)), false);
            entries.add(new LogEntry(1, 0, LogEntry.COMMAND, command));
        }
        return entries;
    }

    private static AppendRequest request(long previous, List<LogEntry> entries) {
        return new AppendRequest(
                "g",
                "boot",
                FOLLOWER.id(),
                LEADER,
                1,
                previous,
                previous == 0 ? 0 : 1,
                entries,
                previous + entries.size(),
                0);
    }

    private static void append(RaftNode node, AppendRequest request) {
        if (!node.onAppend(request).success()) {
            throw new IllegalStateException("Follower refused append after " + request.prevIndex());
        }
    }

    public static void main(String[] args) {
        try (Simulation sim = Simulation.builder(4).build()) {
            RaftNode node = follower(sim);
            append(node, request(0, initialState()));
            sim.scheduler().runUntil(() -> node.snapshotIndex() == KEYS);
            int bytes = node.stateSnapshot().length;
            long[] reply = new long[SAMPLES];
            long[] total = new long[SAMPLES];
            for (int i = 0; i < WARMUP + SAMPLES; i++) {
                long index = KEYS + i + 1;
                AppendRequest request = request(index - 1, List.of(new LogEntry(1, index, LogEntry.NOOP, new byte[0])));
                long start = System.nanoTime();
                append(node, request);
                long answered = System.nanoTime();
                sim.scheduler().runUntil(() -> node.snapshotIndex() == index);
                long published = System.nanoTime();
                if (i >= WARMUP) {
                    reply[i - WARMUP] = answered - start;
                    total[i - WARMUP] = published - start;
                }
            }
            node.close();
            Arrays.sort(reply);
            Arrays.sort(total);
            System.out.printf(
                    Locale.ROOT,
                    "bytes=%d warmup=%d samples=%d medianReplyMs=%.3f medianPublicationMs=%.3f%n",
                    bytes,
                    WARMUP,
                    SAMPLES,
                    reply[SAMPLES / 2] / 1e6,
                    total[SAMPLES / 2] / 1e6);
        }
    }
}

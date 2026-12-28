package io.fginc.legio.examples.files;

import io.fginc.legio.ClusterInfo;
import io.fginc.legio.LegioConfig;
import io.fginc.legio.LegioNode;
import io.fginc.legio.MemberInfo;
import io.fginc.legio.examples.DemoCluster;
import io.fginc.legio.examples.DemoOutput;
import io.fginc.legio.examples.Demos;
import io.fginc.legio.examples.Expect;
import io.fginc.legio.files.api.FileTreeStats;
import io.fginc.legio.files.api.LegioFiles;
import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Comparator;
import java.util.SplittableRandom;
import java.util.function.UnaryOperator;
import java.util.stream.Stream;

/**
 * Statistics of the file blocks: what each member keeps on its disk, and how much deduplication
 * saves in a tree.
 *
 * <ul>
 *   <li>{@code legio.clusterInfo()}: for each member, {@code MemberInfo.Storage#blocks()} and
 *       {@code #blockBytes()}, the block copies (primary and backup) its block store holds, on disk
 *       with {@code LEGIO_FILES_STORE=disk}. The same figures are the {@code legio_file_blocks} and
 *       {@code legio_file_block_bytes} gauges of {@code /metrics}, and columns of the web console.</li>
 *   <li>{@code files.stats()}: over the whole cluster, the block positions of the tree's files, the
 *       distinct blocks stored, those shared by several files, the ratio, and the retired copies
 *       waiting for deletion.</li>
 * </ul>
 *
 * <p>What you should see: a 12 MiB report, an identical copy and a second version with one block
 * changed take 4 stored blocks instead of 9 (ratio 2.25), each kept on two of the three members;
 * deleting the first version and its copy frees the block only they used, at once.
 *
 * <p>Run it: {@code ./gradlew demo -Pdemo=files-stats}.
 */
public final class BlockStatsDemo {

    private static final int MB = 1024 * 1024;
    private static final int BLOCK = 4 * MB;

    private BlockStatsDemo() {}

    public static void main(String[] args) throws Exception {
        Demos.main("files-stats");
    }

    public static void run(DemoOutput out) throws Exception {
        Path dataDirs = Files.createTempDirectory("legio-block-stats-demo");
        try (DemoCluster cluster = DemoCluster.withSlots(3)) {
            LegioNode node1 = cluster.start(0, onDisk(dataDirs.resolve("node-1")));
            LegioNode node2 = cluster.start(1, onDisk(dataDirs.resolve("node-2")));
            LegioNode node3 = cluster.start(2, onDisk(dataDirs.resolve("node-3")));
            cluster.awaitMembers(3, node1, node2, node3);
            LegioFiles reports = LegioFiles.on(node1, "reports");

            out.step("a 12 MiB report, an identical copy, and a second version with its last block changed");
            byte[] v1 = bytes(3 * BLOCK, 1);
            byte[] v2 = v1.clone();
            new SplittableRandom(2).nextBytes(v2);
            System.arraycopy(v1, 0, v2, 0, 2 * BLOCK);
            reports.write("q4-v1.pdf", new ByteArrayInputStream(v1));
            reports.write("q4-copy.pdf", new ByteArrayInputStream(v1));
            reports.write("q4-v2.pdf", new ByteArrayInputStream(v2));

            FileTreeStats stats = reports.stats();
            show(out, stats);
            Expect.that(stats.fileBlocks() == 9, "3 files of 3 blocks: 9 block positions");
            Expect.that(stats.storedBlocks() == 4, "4 distinct blocks: the 3 of v1, the changed one of v2");
            Expect.that(stats.sharedBlocks() == 3, "the blocks of v1 are shared with its copy (and 2 of them with v2)");
            Expect.that(stats.pendingGenerations() == 0, "nothing waits for deletion");

            out.step("what each member keeps on its disk (clusterInfo, one backup: each block on 2 members)");
            long copies = memberBlocks(out, node2, 8);
            Expect.that(copies == 8, "4 stored blocks x 2 copies = 8 block files over the members");

            out.step("the first version and its copy are deleted: the block only they used is freed at once");
            reports.delete("q4-v1.pdf");
            reports.delete("q4-copy.pdf");
            stats = reports.stats();
            show(out, stats);
            Expect.that(stats.fileBlocks() == 3 && stats.storedBlocks() == 3, "v2 alone: 3 blocks, 3 stored");
            Expect.that(stats.sharedBlocks() == 0, "no block shared any more");
            Expect.that(stats.pendingGenerations() == 0, "the freed block was deleted on both its members");
            copies = memberBlocks(out, node2, 6);
            Expect.that(copies == 6, "3 stored blocks x 2 copies");
        } finally {
            deleteRecursively(dataDirs);
        }
    }

    private static void show(DemoOutput out, FileTreeStats s) {
        out.printf(
                "reports: %d block positions, %d blocks stored, %d shared, ratio %.2f, %d pending deletion",
                s.fileBlocks(), s.storedBlocks(), s.sharedBlocks(), s.deduplicationRatio(), s.pendingGenerations());
    }

    /**
     * Prints each member's block figures from {@code clusterInfo()} and returns their total, once it
     * reaches {@code expected} or after 5 s: a backup copy may land a moment after the write returned.
     */
    private static long memberBlocks(DemoOutput out, LegioNode node, long expected) throws Exception {
        long deadline = System.nanoTime() + 5_000_000_000L;
        ClusterInfo info;
        long total;
        do {
            info = node.clusterInfo().get();
            total = info.members().stream()
                    .mapToLong(m -> m.storage().map(MemberInfo.Storage::blocks).orElse(0L))
                    .sum();
            if (total != expected) {
                Thread.sleep(50);
            }
        } while (total != expected && System.nanoTime() < deadline);
        for (MemberInfo m : info.members()) {
            MemberInfo.Storage s = m.storage().orElse(MemberInfo.Storage.EMPTY);
            out.printf(
                    "  member %s:%d  %d blocks, %.1f MiB",
                    m.member().host(), m.member().port(), s.blocks(), s.blockBytes() / (double) MB);
        }
        return total;
    }

    /** Blocks on disk under {@code dir}. */
    private static UnaryOperator<LegioConfig.Builder> onDisk(Path dir) {
        return config -> config.dataDir(dir).fileStorage(LegioConfig.FileStorage.DISK);
    }

    private static byte[] bytes(int length, long seed) {
        byte[] bytes = new byte[length];
        new SplittableRandom(seed).nextBytes(bytes);
        return bytes;
    }

    private static void deleteRecursively(Path dir) throws IOException {
        try (Stream<Path> walk = Files.walk(dir)) {
            for (Path p : walk.sorted(Comparator.reverseOrder()).toList()) {
                Files.deleteIfExists(p);
            }
        }
    }
}

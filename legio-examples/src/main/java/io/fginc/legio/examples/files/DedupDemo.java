package io.fginc.legio.examples.files;

import io.fginc.legio.LegioConfig;
import io.fginc.legio.LegioNode;
import io.fginc.legio.examples.DemoCluster;
import io.fginc.legio.examples.DemoOutput;
import io.fginc.legio.examples.Demos;
import io.fginc.legio.examples.Expect;
import io.fginc.legio.files.api.FileTreeConfig;
import io.fginc.legio.files.api.LegioFiles;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.Comparator;
import java.util.SplittableRandom;
import java.util.function.UnaryOperator;
import java.util.stream.Stream;

/**
 * Deduplicated blocks: a file tree stores each distinct 4 MiB block once, whatever the number of
 * files, versions or positions holding it. Nightly copies of a dataset that changes a little take
 * the space of what changed. It is on by default for plain trees; {@code FileTreeConfig.builder()
 * .deduplicated(false)} turns it off for one tree (an encrypted tree has it off unless asked).
 *
 * <p>What you should see: six nightly snapshots of a 16 MiB dataset, one block of which changes
 * each night, written to a deduplicated tree and to a tree without deduplication; the blocks each
 * tree stores, and the ratio; the snapshots read back the same; the old snapshots deleted, and the
 * blocks only they used freed.
 *
 * <p>Run it: {@code ./gradlew demo -Pdemo=files-dedup}.
 */
public final class DedupDemo {

    private static final int MB = 1024 * 1024;
    private static final int BLOCK = 4 * MB;
    private static final int BLOCKS = 4;
    private static final int NIGHTS = 6;

    private DedupDemo() {}

    public static void main(String[] args) throws Exception {
        Demos.main("files-dedup");
    }

    public static void run(DemoOutput out) throws Exception {
        // Blocks on disk keep the heap small: the tree without deduplication stores 24 blocks twice.
        Path dataDirs = Files.createTempDirectory("legio-dedup-demo");
        try (DemoCluster cluster = DemoCluster.withSlots(2)) {
            LegioNode node1 = cluster.start(0, settings(dataDirs.resolve("node-1")));
            LegioNode node2 = cluster.start(1, settings(dataDirs.resolve("node-2")));
            cluster.awaitMembers(2, node1, node2);

            out.step(NIGHTS + " nightly snapshots of a " + BLOCKS * BLOCK / MB
                    + " MiB dataset, one 4 MiB block changing each night, into two trees");
            for (String tree : new String[] {"backups", "plain"}) {
                LegioFiles files = LegioFiles.on(node1, tree);
                long start = System.nanoTime();
                for (int night = 1; night <= NIGHTS; night++) {
                    try (OutputStream file = files.newOutputStream("night-" + night + ".bin")) {
                        for (int block = 0; block < BLOCKS; block++) {
                            file.write(block(block, night));
                        }
                    }
                }
                double seconds = (System.nanoTime() - start) / 1e9;
                long logical = (long) NIGHTS * BLOCKS * BLOCK;
                out.printf(
                        "%-8s %d MiB written in %.2f s (%.0f MiB/s), %d blocks stored (%d MiB)",
                        tree,
                        logical / MB,
                        seconds,
                        logical / MB / seconds,
                        stored(node1, tree),
                        stored(node1, tree) * BLOCK / MB);
            }
            long deduplicated = stored(node1, "backups");
            long plain = stored(node1, "plain");
            out.printf(
                    "deduplication ratio: %.1f (%d blocks instead of %d)",
                    (double) plain / deduplicated, deduplicated, plain);
            Expect.that(plain == (long) NIGHTS * BLOCKS, "without deduplication, every block of every night");
            Expect.that(
                    deduplicated == BLOCKS + NIGHTS - 1, "with it, the first night's blocks and one per later night");

            out.step("every snapshot reads back the same from the other node");
            for (int night = 1; night <= NIGHTS; night++) {
                try (InputStream in = LegioFiles.on(node2, "backups").newInputStream("night-" + night + ".bin")) {
                    for (int block = 0; block < BLOCKS; block++) {
                        Expect.that(
                                Arrays.equals(in.readNBytes(BLOCK), block(block, night)),
                                "night " + night + ", block " + block + " reads back");
                    }
                }
            }
            out.printf("%d snapshots, %d MiB, byte for byte", NIGHTS, NIGHTS * BLOCKS * BLOCK / MB);

            out.step("the first " + (NIGHTS - 1) + " snapshots are deleted: the blocks only they used go");
            for (int night = 1; night < NIGHTS; night++) {
                LegioFiles.on(node2, "backups").delete("night-" + night + ".bin");
            }
            out.printf("backups: %d blocks stored, those of the last night", stored(node1, "backups"));
            Expect.that(stored(node1, "backups") == BLOCKS, "only the last night's blocks are left");
        } finally {
            deleteRecursively(dataDirs);
        }
    }

    /** Demo settings, blocks on disk, and the tree {@code plain} without deduplication. */
    private static UnaryOperator<LegioConfig.Builder> settings(Path dir) {
        return config -> config.dataDir(dir)
                .fileStorage(LegioConfig.FileStorage.DISK)
                .storagePolicy(
                        "plain", FileTreeConfig.builder().deduplicated(false).build());
    }

    /** Distinct blocks a tree stores (each held by two nodes), from {@code LegioFiles.stats()}. */
    private static long stored(LegioNode node, String tree) throws IOException {
        return LegioFiles.on(node, tree).stats().storedBlocks();
    }

    /** Block {@code index} of the dataset on {@code night}: block {@code i} changes on nights i+1, i+1+4, ... */
    private static byte[] block(int index, int night) {
        int changed = 0;
        for (int n = 2; n <= night; n++) {
            if ((n - 2) % BLOCKS == index) {
                changed = n;
            }
        }
        byte[] bytes = new byte[BLOCK];
        new SplittableRandom(31L * index + changed).nextBytes(bytes);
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

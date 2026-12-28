package io.fginc.legio.examples.files;

import io.fginc.legio.LegioConfig;
import io.fginc.legio.LegioNode;
import io.fginc.legio.Redundancy;
import io.fginc.legio.examples.DemoCluster;
import io.fginc.legio.examples.DemoOutput;
import io.fginc.legio.examples.Demos;
import io.fginc.legio.examples.Expect;
import io.fginc.legio.files.api.LegioFiles;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.io.RandomAccessFile;
import java.io.UncheckedIOException;
import java.nio.file.DirectoryNotEmptyException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.attribute.FileTime;
import java.security.DigestInputStream;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.Comparator;
import java.util.HexFormat;
import java.util.Map;
import java.util.SplittableRandom;
import java.util.TreeMap;
import java.util.function.UnaryOperator;
import java.util.stream.Stream;

/**
 * File blocks on disk: {@code LegioConfig.builder().fileStorage(FileStorage.DISK)} (or
 * {@code LEGIO_FILES_STORE=disk}) keeps the 4 MiB blocks of {@code LegioFiles.on(legio, ...)} in files under
 * each node's data directory ({@code <data dir>/blocks/<partition>/<id>}) instead of the heap. A block
 * is written to a temporary file, synced, then renamed; a CRC-32C guards it. Only references stay in
 * memory, so the files of the cluster can outgrow its memory.
 *
 * <p>What you should see: the same 64 MiB written and read on two nodes in memory, then on disk,
 * with their throughputs; the block files of each node; a node stopped and started again on its data
 * directory, which finds its blocks (not one file rewritten); a block file damaged on purpose, read
 * right anyway from the other copy (the node logs a warning and sets the file aside).
 *
 * <p>Run it: {@code ./gradlew demo -Pdemo=files-on-disk}.
 */
public final class DiskBlocksDemo {

    private static final int MB = 1024 * 1024;
    private static final int SIZE = 64 * MB;

    private DiskBlocksDemo() {}

    public static void main(String[] args) throws Exception {
        Demos.main("files-on-disk");
    }

    public static void run(DemoOutput out) throws Exception {
        out.step("64 MiB written on node 1 and read on node 2, blocks in memory (the default)");
        try (DemoCluster cluster = DemoCluster.withSlots(2)) {
            LegioNode node1 = cluster.start(0);
            LegioNode node2 = cluster.start(1);
            cluster.awaitMembers(2, node1, node2);
            writeAndRead(out, node1, node2);
        }

        Path dataDirs = Files.createTempDirectory("legio-blocks-demo");
        try (var _ = new DataDirectory(dataDirs);
                DemoCluster cluster = DemoCluster.withSlots(2)) {
            out.step("the same on two nodes whose blocks are on disk, under their data directory");
            LegioNode node1 = cluster.start(0, onDisk(dataDirs.resolve("node-1")));
            LegioNode node2 = cluster.start(1, onDisk(dataDirs.resolve("node-2")));
            cluster.awaitMembers(2, node1, node2);
            String sha = writeAndRead(out, node1, node2);
            DemoCluster.awaitRedundancy(node1, Redundancy.SAFE);
            Map<Path, FileTime> blocks1 = blockFiles(dataDirs.resolve("node-1"));
            Map<Path, FileTime> blocks2 = blockFiles(dataDirs.resolve("node-2"));
            out.printf("node 1: %d block files, %d MiB", blocks1.size(), bytes(blocks1) / MB);
            out.printf("node 2: %d block files, %d MiB (each block has 2 copies)", blocks2.size(), bytes(blocks2) / MB);
            out.println("for instance "
                    + dataDirs.relativize(blocks1.keySet().iterator().next()));
            Expect.that(blocks1.size() + blocks2.size() == 2 * 16, "16 blocks of 4 MiB, twice");

            out.step("node 1 stops and starts again on its data directory: its blocks are still there");
            node1.shutdown();
            LegioNode again = cluster.start(0, onDisk(dataDirs.resolve("node-1")));
            DemoCluster.awaitRedundancy(again, Redundancy.SAFE);
            Map<Path, FileTime> after = blockFiles(dataDirs.resolve("node-1"));
            long untouched = blocks1.entrySet().stream()
                    .filter(e -> e.getValue().equals(after.get(e.getKey())))
                    .count();
            out.printf(
                    "node 1 holds %d block files again, %d of them untouched since before the restart",
                    after.size(), untouched);
            Expect.that(untouched == blocks1.size(), "the restarted node kept its blocks, none was copied again");
            String readOnRestarted = sha256(LegioFiles.on(again, "docs").newInputStream("data.bin"));
            out.println("read on node 1:  sha-256 " + readOnRestarted);
            Expect.that(readOnRestarted.equals(sha), "the restarted node reads the same bytes");

            out.step("one block file of node 2 is damaged: the read still gives the right bytes");
            Path damaged = blocks2.keySet().iterator().next();
            try (RandomAccessFile raw = new RandomAccessFile(damaged.toFile(), "rw")) {
                raw.seek(raw.length() / 2);
                int b = raw.read();
                raw.seek(raw.length() / 2);
                raw.write(b ^ 0xff);
            }
            out.println("flipped one byte of " + dataDirs.relativize(damaged));
            String readOn2 = sha256(LegioFiles.on(node2, "docs").newInputStream("data.bin"));
            String readOn1 = sha256(LegioFiles.on(again, "docs").newInputStream("data.bin"));
            out.println("read on node 2:  sha-256 " + readOn2);
            out.println("read on node 1:  sha-256 " + readOn1);
            Expect.that(readOn2.equals(sha) && readOn1.equals(sha), "both nodes read the right bytes");
            out.println(
                    "(when node 2 is the primary of that block it logs a warning and moves the file to blocks/corrupt/;");
            out.println(" otherwise its background check finds it within seconds; the other copy is copied back)");
        }
    }

    /** Demo settings plus blocks on disk under {@code dir}, the node's data directory. */
    private static UnaryOperator<LegioConfig.Builder> onDisk(Path dir) {
        return config -> config.persistIdentity(true)
                .dataDir(dir)
                .fileStorage(LegioConfig.FileStorage.DISK)
                .fileStorageScrubRate(64L * MB);
    }

    /** Writes {@link #SIZE} bytes on {@code writer}, reads them on {@code reader}; returns their SHA-256. */
    private static String writeAndRead(DemoOutput out, LegioNode writer, LegioNode reader) throws IOException {
        LegioFiles docs = LegioFiles.on(writer, "docs");
        MessageDigest written = sha();
        SplittableRandom random = new SplittableRandom(2026);
        byte[] chunk = new byte[MB];
        long start = System.nanoTime();
        try (OutputStream file = docs.newOutputStream("data.bin")) {
            for (int sent = 0; sent < SIZE; sent += chunk.length) {
                random.nextBytes(chunk);
                written.update(chunk);
                file.write(chunk);
            }
        }
        double writeSeconds = (System.nanoTime() - start) / 1e9;
        start = System.nanoTime();
        String read = sha256(LegioFiles.on(reader, "docs").newInputStream("data.bin"));
        double readSeconds = (System.nanoTime() - start) / 1e9;
        String sha = HexFormat.of().formatHex(written.digest()).substring(0, 16) + "...";
        out.printf(
                "written in %.2f s (%.0f MiB/s), read on the other node in %.2f s (%.0f MiB/s)",
                writeSeconds, SIZE / MB / writeSeconds, readSeconds, SIZE / MB / readSeconds);
        out.println("sha-256 written " + sha + ", read " + read);
        Expect.that(read.equals(sha), "the other node reads the same bytes");
        return sha;
    }

    /** The block files under a node's data directory, with their modification times. */
    private static Map<Path, FileTime> blockFiles(Path dataDir) throws IOException {
        Map<Path, FileTime> files = new TreeMap<>();
        try (Stream<Path> walk = Files.walk(dataDir.resolve("blocks"))) {
            for (Path p : walk.filter(Files::isRegularFile).toList()) {
                if (p.getParent().getFileName().toString().matches("\\d+")) {
                    files.put(p, Files.getLastModifiedTime(p));
                }
            }
        }
        return files;
    }

    private static long bytes(Map<Path, FileTime> files) throws IOException {
        long total = 0;
        for (Path p : files.keySet()) {
            total += Files.size(p);
        }
        return total;
    }

    private static String sha256(InputStream in) throws IOException {
        MessageDigest digest = sha();
        try (InputStream digesting = new DigestInputStream(in, digest)) {
            digesting.transferTo(OutputStream.nullOutputStream());
        }
        return HexFormat.of().formatHex(digest.digest()).substring(0, 16) + "...";
    }

    private static MessageDigest sha() {
        try {
            return MessageDigest.getInstance("SHA-256");
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException("every JDK has SHA-256", e);
        }
    }

    // Close after the cluster. A cleanup failure must not replace a failure in the demo or shutdown.
    record DataDirectory(Path dir) implements AutoCloseable {
        @Override
        public void close() throws IOException {
            Path current = dir;
            try (Stream<Path> walk = Files.walk(dir)) {
                for (Path p : walk.sorted(Comparator.reverseOrder()).toList()) {
                    current = p;
                    Files.deleteIfExists(p);
                }
            } catch (IOException | UncheckedIOException failure) {
                describeRemaining(failure, current);
                throw failure;
            }
        }

        void describeRemaining(Throwable failure, Path current) {
            // Other nodes may not have been visited yet. Keep their files out of the snapshot.
            Path root = failure instanceof DirectoryNotEmptyException ? current : dir;
            try (Stream<Path> remaining = Files.walk(root)) {
                failure.addSuppressed(new IOException("Remaining under " + dir + " (first 64): "
                        + remaining.skip(1).limit(64).map(dir::relativize).toList()));
            } catch (IOException | RuntimeException snapshotFailure) {
                failure.addSuppressed(snapshotFailure);
            }
        }
    }
}

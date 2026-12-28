package io.fginc.legio.examples.files;

import io.fginc.legio.LegioNode;
import io.fginc.legio.examples.DemoCluster;
import io.fginc.legio.examples.DemoOutput;
import io.fginc.legio.examples.Demos;
import io.fginc.legio.examples.Expect;
import io.fginc.legio.files.api.LegioFiles;
import java.io.ByteArrayInputStream;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.util.List;
import java.util.stream.Stream;

/**
 * Directories: moving a whole directory is one atomic step, whatever it holds, and listing a
 * directory reads that directory alone, whatever the size of the tree.
 *
 * <p>What you should see: node 1 fills {@code projects/apollo} with 1,000 files in 20 directories
 * and a 12 MiB file; node 2 lists one of them in about a millisecond; node 2 moves the whole
 * directory to {@code archive/2026/apollo} with {@code Files.move(..., ATOMIC_MOVE)} in a few
 * milliseconds (no byte is copied); node 1 finds everything at the new place and nothing at the old.
 *
 * <p>Run it: {@code ./gradlew demo -Pdemo=directories}.
 */
public final class DirectoryDemo {

    private static final int SUBDIRECTORIES = 20;
    private static final int FILES_EACH = 50;
    private static final int BIG = 12 * 1024 * 1024;

    private DirectoryDemo() {}

    public static void main(String[] args) throws Exception {
        Demos.main("directories");
    }

    public static void run(DemoOutput out) throws Exception {
        try (DemoCluster cluster = DemoCluster.withSlots(2)) {
            LegioNode node1 = cluster.start(0);
            LegioNode node2 = cluster.start(1);
            cluster.awaitMembers(2, node1, node2);
            LegioFiles docsOn1 = LegioFiles.on(node1, "docs");
            LegioFiles docsOn2 = LegioFiles.on(node2, "docs");

            out.step("node 1 fills projects/apollo: 20 directories of 50 files, and a 12 MiB file (3 blocks)");
            for (int d = 0; d < SUBDIRECTORIES; d++) {
                String dir = "projects/apollo/" + String.format("module-%02d", d);
                docsOn1.createDirectories(dir);
                for (int f = 0; f < FILES_EACH; f++) {
                    docsOn1.write(dir + "/note-" + f + ".txt", text("module " + d + ", note " + f));
                }
            }
            docsOn1.write("projects/apollo/telemetry.bin", new ByteArrayInputStream(new byte[BIG]));
            out.printf(
                    "%,d files in %d directories, plus telemetry.bin (%,d bytes)",
                    SUBDIRECTORIES * FILES_EACH, SUBDIRECTORIES, docsOn1.size("projects/apollo/telemetry.bin"));

            out.step("node 2 lists one directory: it reads that directory's index, not the whole tree");
            long start = System.nanoTime();
            List<String> module7 = docsOn2.list("projects/apollo/module-07");
            out.printf(
                    "projects/apollo/module-07: %d names (%s ... %s) in %.2f ms",
                    module7.size(), module7.getFirst(), module7.getLast(), millisSince(start));
            Expect.that(module7.size() == FILES_EACH, "the listing holds the 50 files");

            out.step("node 2 moves the whole directory, atomically: one step, nothing copied");
            docsOn2.createDirectories("archive/2026");
            Path from = docsOn2.path("projects/apollo");
            Path to = docsOn2.path("archive/2026/apollo");
            start = System.nanoTime();
            Files.move(from, to, StandardCopyOption.ATOMIC_MOVE);
            out.printf("Files.move(%s, %s, ATOMIC_MOVE) in %.2f ms", from.toUri(), to.toUri(), millisSince(start));

            out.step("node 1 finds everything at the new place, nothing at the old one");
            out.println("projects/: " + docsOn1.list("projects"));
            out.println("archive/2026/: " + docsOn1.list("archive/2026"));
            String note = new String(
                    docsOn1.newInputStream("archive/2026/apollo/module-19/note-49.txt")
                            .readAllBytes(),
                    StandardCharsets.UTF_8);
            out.println("archive/2026/apollo/module-19/note-49.txt: " + note);
            long count;
            try (Stream<Path> walk = Files.walk(docsOn1.path("archive/2026/apollo"))) {
                count = walk.filter(Files::isRegularFile).count();
            }
            out.printf("files below archive/2026/apollo: %,d", count);
            Expect.that(!docsOn1.exists("projects/apollo"), "the old place is empty");
            Expect.that(note.equals("module 19, note 49"), "a moved file reads the same");
            Expect.that(count == SUBDIRECTORIES * FILES_EACH + 1, "every file moved");
            Expect.that(docsOn1.size("archive/2026/apollo/telemetry.bin") == BIG, "the big file moved without a copy");
        }
    }

    private static InputStream text(String s) {
        return new ByteArrayInputStream(s.getBytes(StandardCharsets.UTF_8));
    }

    private static double millisSince(long nanos) {
        return (System.nanoTime() - nanos) / 1e6;
    }
}

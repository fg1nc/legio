package io.fginc.legio.examples.files;

import io.fginc.legio.LegioNode;
import io.fginc.legio.examples.DemoCluster;
import io.fginc.legio.examples.DemoOutput;
import io.fginc.legio.examples.Demos;
import io.fginc.legio.examples.Expect;
import io.fginc.legio.files.api.LegioFiles;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.DigestInputStream;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.HexFormat;
import java.util.List;
import java.util.Random;
import java.util.stream.Stream;

/**
 * Shared files: {@code LegioFiles.on(legio, "docs")} is a file tree shared by the whole cluster. Contents are
 * cut into blocks of 4 MiB stored like map entries, so replicated; streams never hold more than one
 * block in memory. The same files are reachable through {@code java.nio.file}, as {@code legio:} paths.
 *
 * <p>What you should see: a 10 MiB file written as a stream on node 1 and read on node 2 with the
 * same SHA-256; a local file copied to {@code legio:/docs/...} with {@code Files.copy}; a listing, a
 * rename, a deletion.
 *
 * <p>Run it: {@code ./gradlew demo -Pdemo=files}.
 */
public final class FilesDemo {

    private static final int SIZE = 10 * 1024 * 1024;

    private FilesDemo() {}

    public static void main(String[] args) throws Exception {
        Demos.main("files");
    }

    public static void run(DemoOutput out) throws Exception {
        try (DemoCluster cluster = DemoCluster.withSlots(2)) {
            LegioNode node1 = cluster.start(0);
            LegioNode node2 = cluster.start(1);
            cluster.awaitMembers(2, node1, node2);
            LegioFiles docsOn1 = LegioFiles.on(node1, "docs");
            LegioFiles docsOn2 = LegioFiles.on(node2, "docs");

            out.step("node 1 writes a 10 MiB file as a stream; it appears when the stream closes");
            docsOn1.createDirectories("reports/2026");
            MessageDigest written = sha256();
            Random random = new Random(2026);
            byte[] chunk = new byte[64 * 1024];
            try (OutputStream file = docsOn1.newOutputStream("reports/2026/q4.bin")) {
                for (int sent = 0; sent < SIZE; sent += chunk.length) {
                    random.nextBytes(chunk);
                    written.update(chunk);
                    file.write(chunk);
                }
            }
            out.printf("written: %,d bytes, sha-256 %s", docsOn1.size("reports/2026/q4.bin"), hex(written));

            out.step("node 2 reads it as a stream");
            MessageDigest read = sha256();
            try (InputStream in = new DigestInputStream(docsOn2.newInputStream("reports/2026/q4.bin"), read)) {
                in.transferTo(OutputStream.nullOutputStream());
            }
            out.println("read on node 2:  sha-256 " + hex(read));
            Expect.that(MessageDigest.isEqual(written.digest(), read.digest()), "node 2 reads the same bytes");

            out.step("java.nio.file: Files.copy from a local file to legio:/docs/...");
            Path local = Files.createTempFile("legio-demo-", ".txt");
            try {
                Files.writeString(local, "Divide et impera.\n");
                // legio:/<tree>/<path> names the cluster that has a node in this JVM.
                Path motto = Path.of(URI.create("legio:/docs/motto.txt"));
                Files.copy(local, motto);
                out.println(motto.toUri() + ": " + Files.size(motto) + " bytes");
                String onNode2 = new String(docsOn2.newInputStream("motto.txt").readAllBytes(), StandardCharsets.UTF_8);
                out.println("node 2 reads motto.txt: " + onNode2.strip());
                Expect.that(onNode2.equals("Divide et impera.\n"), "node 2 reads the copied file");

                out.step("rename and list, with LegioFiles or java.nio.file alike");
                docsOn2.move("reports/2026/q4.bin", "reports/q4-final.bin");
                Files.move(motto, motto.resolveSibling("devise.txt"));
                out.println("docs/: " + docsOn1.list(""));
                out.println("docs/reports/: " + docsOn1.list("reports"));
                try (Stream<Path> root = Files.list(docsOn1.path(""))) {
                    root.forEach(path -> out.println("  " + path.toUri() + (Files.isDirectory(path) ? "/" : "")));
                }
                Expect.that(
                        docsOn1.list("reports").equals(List.of("2026", "q4-final.bin")),
                        "the renamed file is listed in reports/");

                out.step("delete");
                docsOn1.delete("reports/q4-final.bin");
                Files.delete(Path.of(URI.create("legio:/docs/devise.txt")));
                out.println("docs/reports/ after deletion: " + docsOn2.list("reports"));
                Expect.that(!docsOn2.exists("reports/q4-final.bin"), "the deleted file is gone for node 2");
            } finally {
                Files.deleteIfExists(local);
            }
        }
    }

    private static MessageDigest sha256() {
        try {
            return MessageDigest.getInstance("SHA-256");
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException("every JDK has SHA-256", e);
        }
    }

    /** The first 16 hex digits of the digest so far, without finishing it. */
    private static String hex(MessageDigest digest) {
        try {
            MessageDigest copy = (MessageDigest) digest.clone();
            return HexFormat.of().formatHex(copy.digest()).substring(0, 16) + "...";
        } catch (CloneNotSupportedException e) {
            throw new IllegalStateException("the JDK's SHA-256 can be cloned", e);
        }
    }
}

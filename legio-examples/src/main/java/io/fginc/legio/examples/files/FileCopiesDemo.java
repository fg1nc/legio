package io.fginc.legio.examples.files;

import io.fginc.legio.ClusterInfo;
import io.fginc.legio.LegioNode;
import io.fginc.legio.Redundancy;
import io.fginc.legio.examples.Await;
import io.fginc.legio.examples.ChildNode;
import io.fginc.legio.examples.DemoCluster;
import io.fginc.legio.examples.DemoOutput;
import io.fginc.legio.examples.Demos;
import io.fginc.legio.examples.Expect;
import io.fginc.legio.files.api.LegioFiles;
import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.time.Duration;
import java.util.Arrays;
import java.util.Random;

/**
 * Copies of a file: an upload is confirmed once every copy the cluster allows is written, so the
 * loss of a node right after it loses nothing. {@code LEGIO_FILES_MIN_COPIES}
 * ({@code LegioConfig.Builder#fileMinCopies}) asks for a firm number instead.
 *
 * <p>What you should see: ten files uploaded, a node killed at once, the ten files read on the
 * other; an upload refused, with the reason, when the second copy has no room for it, and nothing
 * published; with at least 2 copies asked for, a lone node that refuses uploads until another joins;
 * with 1 asked for, uploads taken without their second copy, which {@code clusterInfo()} counts and
 * reports {@code AT_RISK} until a node with room holds them.
 *
 * <p>Run it: {@code ./gradlew demo -Pdemo=files-copies}.
 */
public final class FileCopiesDemo {

    private static final int FILES = 10;
    private static final int SIZE = 1024 * 1024;

    private FileCopiesDemo() {}

    public static void main(String[] args) throws Exception {
        Demos.main("files-copies");
    }

    public static void run(DemoOutput out) throws Exception {
        out.step("ten files uploaded to two nodes, then one node is killed");
        try (DemoCluster cluster = DemoCluster.withSlots(2)) {
            LegioNode node1 = cluster.start(0);
            ChildNode node2 = cluster.startInChildJvm(1);
            DemoCluster.awaitRedundancy(node1, Redundancy.SAFE);
            LegioFiles docs = LegioFiles.on(node1, "docs");
            for (int i = 0; i < FILES; i++) {
                docs.write("report-" + i, new ByteArrayInputStream(content(i)));
            }
            node2.kill();
            int intact = 0;
            for (int i = 0; i < FILES; i++) {
                if (Arrays.equals(content(i), docs.newInputStream("report-" + i).readAllBytes())) {
                    intact++;
                }
            }
            out.println("files intact on the surviving node: " + intact + " of " + FILES);
            Expect.that(intact == FILES, "every confirmed file survives the loss of a node");
        }

        out.step("the second node has no room for blocks: the upload is refused, not half stored");
        try (DemoCluster cluster = DemoCluster.withSlots(2)) {
            LegioNode node1 = cluster.start(0);
            cluster.start(1, config -> config.fileStorageMaxBytes(1));
            DemoCluster.awaitRedundancy(node1, Redundancy.SAFE);
            LegioFiles docs = LegioFiles.on(node1, "docs");
            refused(out, docs);
            Expect.that(docs.list("").isEmpty(), "a refused upload publishes nothing");
        }

        out.step("fileMinCopies(2): a lone node refuses uploads until another joins");
        try (DemoCluster cluster = DemoCluster.withSlots(2)) {
            LegioNode node1 =
                    cluster.start(0, config -> config.fileMinCopies(2).operationTimeout(Duration.ofSeconds(2)));
            LegioFiles docs = LegioFiles.on(node1, "docs");
            refused(out, docs);
            cluster.start(1, config -> config.fileMinCopies(2));
            DemoCluster.awaitRedundancy(node1, Redundancy.SAFE);
            docs.write("report", new ByteArrayInputStream(content(0)));
            out.println("with a second node: " + docs.list(""));
            Expect.that(docs.exists("report"), "two nodes hold the two copies asked for");
        }

        out.step("fileMinCopies(1): files are taken with one copy, and clusterInfo() says so");
        try (DemoCluster cluster = DemoCluster.withSlots(2)) {
            LegioNode node1 = cluster.start(0, config -> config.fileMinCopies(1));
            LegioNode full = cluster.start(1, config -> config.fileMinCopies(1).fileStorageMaxBytes(1));
            DemoCluster.awaitRedundancy(node1, Redundancy.SAFE);
            LegioFiles docs = LegioFiles.on(node1, "docs");
            int taken = 0;
            for (int i = 0; i < FILES; i++) {
                try {
                    docs.write("report-" + i, new ByteArrayInputStream(content(i)));
                    taken++;
                } catch (IOException e) {
                    // its first copy belongs on the full node
                }
            }
            Expect.that(taken > 0, "files whose first copy has room are taken");
            ClusterInfo atRisk = Await.value("blocks lacking a copy", () -> {
                ClusterInfo info = node1.clusterInfo().join();
                return info.blocksAtRisk() > 0 ? info : null;
            });
            out.println("a file taken with one copy: redundancy " + atRisk.redundancy());
            Expect.that(atRisk.redundancy() == Redundancy.AT_RISK, "a block lacking a copy is a risk");
            full.close();
            cluster.start(1, config -> config.fileMinCopies(1));
            ClusterInfo safe = DemoCluster.awaitRedundancy(node1, Redundancy.SAFE);
            out.println("with a second node that has room: " + safe.redundancy() + ", " + safe.blocksAtRisk()
                    + " blocks lacking a copy");
        }
    }

    private static void refused(DemoOutput out, LegioFiles docs) {
        try {
            docs.write("report", new ByteArrayInputStream(content(0)));
        } catch (IOException e) {
            out.println("refused: " + e.getMessage());
            return;
        }
        throw new IllegalStateException("Demo expectation failed: the upload is refused");
    }

    private static byte[] content(int seed) {
        byte[] bytes = new byte[SIZE];
        new Random(seed).nextBytes(bytes);
        return bytes;
    }
}

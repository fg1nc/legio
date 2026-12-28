package io.fginc.legio.console;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.fginc.legio.LegioConfig;
import io.fginc.legio.LegioNode;
import io.fginc.legio.TestPorts;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Random;
import java.util.UUID;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/** A scripted session on two nodes: upload on one, list, read and download on the other. */
class FileCommandsTest {

    private final List<LegioNode> started = new ArrayList<>();

    @TempDir
    Path tmp;

    @AfterEach
    void stop() {
        started.forEach(LegioNode::shutdown);
    }

    @Test
    void uploadOnOneNodeDownloadOnTheOther() throws IOException {
        int[] ports = TestPorts.free(2);
        String cluster = "demo-" + UUID.randomUUID();
        LegioNode a = start(cluster, ports[0], ports);
        LegioNode b = start(cluster, ports[1], ports);
        await(() -> a.members().size() == 2 && b.members().size() == 2);
        Captured onA = new Captured();
        Captured onB = new Captured();
        ConsoleShell filesA = onA.compute(a);
        ConsoleShell filesB = onB.compute(b);

        byte[] content = new byte[9 * 1024 * 1024 + 17];
        new Random(1).nextBytes(content);
        Path local = Files.write(tmp.resolve("big.bin"), content);
        Files.writeString(tmp.resolve("note.txt"), "bonjour\n");

        filesA.execute("upload " + local + " reports/big.bin");
        assertTrue(
                onA.last().startsWith("uploaded " + local + " -> legio:/demo/reports/big.bin: 9.0 MiB in "),
                onA.last());
        assertTrue(onA.last().endsWith(" MB/s"), onA.last());
        filesA.execute("upload " + tmp.resolve("note.txt") + " note.txt");

        filesB.execute("ls");
        assertEquals(List.of("legio:/demo/: 2 entries", "  file 8 B  note.txt", "  dir    reports"), onB.lines());
        filesB.execute("ls reports");
        assertEquals("  file 9.0 MiB  big.bin", onB.last());
        onB.clear();
        filesB.execute("cat note.txt");
        assertEquals(List.of("bonjour"), onB.lines());

        Path back = tmp.resolve("back.bin");
        filesB.execute("download reports/big.bin " + back);
        assertTrue(onB.last().startsWith("downloaded legio:/demo/reports/big.bin -> " + back), onB.last());
        assertEquals(-1, Files.mismatch(local, back));

        filesB.execute("mkdir archive/2026");
        assertEquals("created legio:/demo/archive/2026", onB.last());
        filesB.execute("mv reports/big.bin archive/2026/big.bin");
        assertEquals("moved legio:/demo/reports/big.bin -> legio:/demo/archive/2026/big.bin", onB.last());
        filesA.execute("rm archive/2026/big.bin");
        assertEquals("deleted legio:/demo/archive/2026/big.bin", onA.last());
        filesA.execute("cat archive/2026/big.bin");
        assertTrue(onA.last().contains("archive/2026/big.bin"), onA.last());
        filesA.execute("cat");
        assertTrue(onA.lines().stream().anyMatch(s -> s.contains("cat <path>")), onA.last());
    }

    private LegioNode start(String cluster, int port, int... seeds) {
        LegioConfig.Builder b = LegioConfig.builder()
                .service(io.fginc.legio.files.api.LegioFiles.SERVICE)
                .service(io.fginc.legio.dataset.api.Datasets.SERVICE)
                .clusterName(cluster)
                .bindAddress("127.0.0.1")
                .persistIdentity(false)
                .publicAddress("127.0.0.1")
                .port(port)
                .portAutoIncrement(false)
                .multicast(false)
                .banner(false)
                .probeInterval(Duration.ofMillis(100))
                .probeTimeout(Duration.ofMillis(50))
                .suspicionTimeout(Duration.ofMillis(1000))
                .syncInterval(Duration.ofMillis(300));
        for (int s : seeds) {
            b.seeds("127.0.0.1:" + s);
        }
        LegioNode legio = LegioNode.start(b.build());
        started.add(legio);
        return legio;
    }

    private static void await(java.util.function.BooleanSupplier condition) {
        long deadline = System.nanoTime() + Duration.ofSeconds(20).toNanos();
        while (!condition.getAsBoolean()) {
            if (System.nanoTime() > deadline) {
                throw new AssertionError("cluster not formed");
            }
            try {
                Thread.sleep(50);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new AssertionError(e);
            }
        }
    }
}

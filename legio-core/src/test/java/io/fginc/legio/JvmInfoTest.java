package io.fginc.legio;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.UUID;
import java.util.concurrent.CompletionException;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class JvmInfoTest {
    private static final String UNREACHABLE_HTTP = "http://127.0.0.1:1/";

    private static LegioConfig.Builder member(String cluster, int port, int seed) {
        return LegioConfig.builder()
                .clusterName(cluster)
                .multicast(false)
                .publicAddress("127.0.0.1")
                .bindAddress("127.0.0.1")
                .persistIdentity(false)
                .port(port)
                .portAutoIncrement(false)
                .seeds("127.0.0.1:" + seed)
                .banner(false)
                .partitionCount(17);
    }

    // A standalone JVM with the metrics provider but no web server.
    public static void main(String[] args) throws Exception {
        try (LegioNode target = LegioNode.start(member(args[0], Integer.parseInt(args[1]), Integer.parseInt(args[2]))
                .nodeId("remote")
                .build())) {
            target.setMemberAttribute("http.url", UNREACHABLE_HTTP);
            System.in.read();
        }
    }

    @Test
    void aLiteObserverAsksTheExactGenerationThroughTheClusterTransport(@TempDir Path temp) throws Exception {
        var links = new LinkCutter();
        String cluster = "jvm-" + UUID.randomUUID();
        int[] ports = TestPorts.free(2);
        try (LegioNode observer = LegioNode.start(member(cluster, ports[0], ports[0])
                .liteMember(true)
                .transportFactory(links)
                .build())) {
            Path log = temp.resolve("jvm.log");
            Process child = new ProcessBuilder(
                            Path.of(System.getProperty("java.home"), "bin", "java")
                                    .toString(),
                            "-Xmx192m",
                            "-cp",
                            System.getProperty("java.class.path"),
                            JvmInfoTest.class.getName(),
                            cluster,
                            "" + ports[1],
                            "" + ports[0])
                    .redirectErrorStream(true)
                    .redirectOutput(log.toFile())
                    .start();
            try {
                long end = System.nanoTime() + TimeUnit.SECONDS.toNanos(20);
                // SWIM can advertise the child to its seed before the child finishes joining.
                // Its deliberately unusable HTTP URL is published only after start() returns.
                MemberInfo peer;
                while (true) {
                    peer = observer.info().members().stream()
                            .filter(m -> m.member().uuid().equals("remote") && m.state() == MemberInfo.State.ALIVE)
                            .filter(m -> UNREACHABLE_HTTP.equals(m.attributes().get("http.url")))
                            .findFirst()
                            .orElse(null);
                    if (peer != null) break;
                    if (!child.isAlive() || System.nanoTime() > end)
                        fail("Remote JVM did not publish its startup attribute: " + Files.readString(log));
                    Thread.sleep(25);
                }
                long generation = peer.generation();
                JvmInfo first = observer.jvmInfo("remote", generation).get(5, TimeUnit.SECONDS);
                assertEquals("remote", first.uuid());
                assertEquals(generation, first.generation());
                assertEquals(Runtime.version().toString(), first.javaVersion());
                assertTrue(first.heapMax() <= (200L << 20) && first.heapMax() >= (150L << 20), first.toString());
                assertTrue(first.heapUsed() > 0 && first.threads() > 0 && first.uptimeMs() > 0);
                assertEquals(-1, first.cpuPercent());
                assertEquals(first, observer.jvmInfo("remote", generation).join());
                assertThrows(
                        CompletionException.class,
                        () -> observer.jvmInfo("remote", generation + 1).join());
                assertThrows(
                        CompletionException.class,
                        () -> observer.jvmInfo("absent", generation).join());
                links.cut(observer.localMember(), peer.member());
                assertThrows(
                        CompletionException.class,
                        () -> observer.jvmInfo("remote", generation).join());
            } finally {
                links.heal();
                child.getOutputStream().close();
                if (!child.waitFor(10, TimeUnit.SECONDS)) child.destroyForcibly();
            }
        }
    }
}

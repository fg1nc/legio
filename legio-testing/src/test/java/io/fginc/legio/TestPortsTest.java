package io.fginc.legio;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.BufferedReader;
import java.io.InputStreamReader;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.HashSet;
import java.util.Set;
import java.util.stream.Collectors;
import org.junit.jupiter.api.Test;

class TestPortsTest {

    @Test
    void portsAreDistinctBelowTheEphemeralRangeAndBindable() throws Exception {
        int[] ports = TestPorts.free(20);
        assertEquals(20, Arrays.stream(ports).distinct().count());
        for (int port : ports) {
            assertTrue(port >= 10_000 && port < 20_000, "port " + port);
            try (ServerSocket socket = new ServerSocket(port, 1, InetAddress.getLoopbackAddress())) {
                assertEquals(port, socket.getLocalPort());
            }
        }
    }

    @Test
    void aPortIsNeverHandedOutTwiceByTheSameJvm() {
        Set<Integer> seen = new HashSet<>();
        for (int i = 0; i < 300; i++) {
            for (int port : TestPorts.free(3)) {
                assertTrue(seen.add(port), "port " + port + " handed out twice");
            }
        }
    }

    @Test
    void aPortLeasedByAnotherJvmIsNeverHandedOut() throws Exception {
        String java = Path.of(System.getProperty("java.home"), "bin", "java").toString();
        Process other = new ProcessBuilder(java, "-cp", System.getProperty("java.class.path"), Holder.class.getName())
                .redirectError(ProcessBuilder.Redirect.INHERIT)
                .start();
        try {
            BufferedReader out = new BufferedReader(new InputStreamReader(other.getInputStream()));
            Set<Integer> held = new HashSet<>();
            for (String port : out.readLine().split(",")) {
                held.add(Integer.parseInt(port));
            }
            assertEquals(2_000, held.size());
            // The other JVM holds a sixth of the range: by chance alone this JVM would draw about 330 of its ports.
            for (int i = 0; i < 1_000; i++) {
                for (int port : TestPorts.free(2)) {
                    assertFalse(held.contains(port), "port " + port + " is leased by the other JVM");
                }
            }
        } finally {
            other.destroy();
        }
    }

    /** Leases ports, tells which, and keeps them until it is destroyed. */
    public static final class Holder {
        public static void main(String[] args) throws Exception {
            int[] ports = TestPorts.free(2_000);
            System.out.println(Arrays.stream(ports).mapToObj(String::valueOf).collect(Collectors.joining(",")));
            System.out.flush();
            Thread.sleep(Long.MAX_VALUE);
        }
    }
}

package io.fginc.legio.examples;

import java.io.IOException;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.util.LinkedHashSet;
import java.util.Set;
import java.util.concurrent.ThreadLocalRandom;

/** Ports for the nodes of a demo, so that a demo never collides with another program. */
final class FreePorts {

    private FreePorts() {}

    /**
     * {@code n} distinct ports free right now on 127.0.0.1, drawn below the ephemeral range (49152
     * and up on macOS, 32768 and up on Linux): a port from that range can be taken by any outgoing
     * connection before the node binds it.
     */
    static int[] free(int n) {
        Set<Integer> ports = new LinkedHashSet<>();
        ThreadLocalRandom random = ThreadLocalRandom.current();
        while (ports.size() < n) {
            try (ServerSocket probe =
                    new ServerSocket(random.nextInt(20_000, 32_000), 1, InetAddress.getByName("127.0.0.1"))) {
                ports.add(probe.getLocalPort());
            } catch (IOException taken) {
                // try another one
            }
        }
        return ports.stream().mapToInt(Integer::intValue).toArray();
    }
}

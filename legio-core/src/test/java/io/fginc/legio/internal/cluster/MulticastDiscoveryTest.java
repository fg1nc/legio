package io.fginc.legio.internal.cluster;

import static io.fginc.legio.internal.cluster.MulticastDiscovery.*;
import static org.junit.jupiter.api.Assertions.*;

import io.fginc.legio.spi.Address;
import java.net.InetAddress;
import java.util.HashMap;
import java.util.List;
import org.junit.jupiter.api.Test;

class MulticastDiscoveryTest {
    private static final InetAddress NIC = InetAddress.ofLiteral("192.0.2.1");
    private static final InetAddress PEER = InetAddress.ofLiteral("192.0.2.2");

    @Test
    void unsignedPeerMustAnnounceItsSourceAddress() {
        assertTrue(acceptUnsigned("192.0.2.2", PEER, false, List.of(NIC)));
        assertFalse(acceptUnsigned("192.0.2.1", PEER, false, List.of(NIC)));
        assertFalse(acceptUnsigned("node.example", PEER, false, List.of(NIC)));
        assertFalse(acceptUnsigned("localhost", PEER, false, List.of(NIC)));
    }

    @Test
    void localDiscoveryAllowsOnlyLocalLoopbackAnnouncements() {
        for (String host : List.of("127.0.0.1", "::1", "localhost")) {
            assertTrue(acceptUnsigned(host, NIC, true, List.of(NIC)));
            assertTrue(acceptUnsigned(host, InetAddress.getLoopbackAddress(), true, List.of(NIC)));
            assertFalse(acceptUnsigned(host, PEER, true, List.of(NIC)));
        }
        assertFalse(acceptUnsigned("192.0.2.1", NIC, true, List.of(NIC)));
        assertFalse(acceptUnsigned("node.example", NIC, true, List.of(NIC)));
    }

    @Test
    void oneHostCannotFillTheTable() {
        var seen = new HashMap<Address, Long>();
        long now = 0;
        for (int port = 1; port <= 2 * MAX_UNSIGNED_CANDIDATES; port++) {
            rememberUnsigned(seen, new Address("192.0.2.66", port), ++now, false);
        }
        assertEquals(MAX_UNSIGNED_PER_HOST, seen.size());
        assertTrue(seen.containsKey(new Address("192.0.2.66", 2 * MAX_UNSIGNED_CANDIDATES)), "newest kept");
        var member = new Address("192.0.2.10", 5701);
        rememberUnsigned(seen, member, ++now, false);
        assertTrue(seen.containsKey(member));
    }

    @Test
    void aFullTableMakesRoomByForgettingTheOldestCandidate() {
        var seen = new HashMap<Address, Long>();
        long now = 0;
        for (int host = 0; host < MAX_UNSIGNED_CANDIDATES; host++) {
            rememberUnsigned(seen, new Address("10.0." + (host / 256) + "." + (host % 256), 5701), ++now, false);
        }
        var oldest = new Address("10.0.0.0", 5701);
        var member = new Address("192.0.2.10", 5701);
        rememberUnsigned(seen, member, ++now, false);
        assertEquals(MAX_UNSIGNED_CANDIDATES, seen.size());
        assertTrue(seen.containsKey(member));
        assertFalse(seen.containsKey(oldest));
    }

    @Test
    void loopbackDiscoveryKeepsManyNodesOfThisMachine() {
        var seen = new HashMap<Address, Long>();
        for (int port = 1; port <= 4 * MAX_UNSIGNED_PER_HOST; port++) {
            rememberUnsigned(seen, new Address("127.0.0.1", port), port, true);
        }
        assertEquals(4 * MAX_UNSIGNED_PER_HOST, seen.size());
    }

    @Test
    void knownCandidatesAreRefreshedInPlace() {
        var seen = new HashMap<Address, Long>();
        var first = new Address("127.0.0.1", 1);
        rememberUnsigned(seen, first, 1, true);
        rememberUnsigned(seen, first, 3, true);
        assertEquals(1, seen.size());
        assertEquals(3L, seen.get(first));
    }
}

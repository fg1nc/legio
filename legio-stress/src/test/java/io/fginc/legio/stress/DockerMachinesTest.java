package io.fginc.legio.stress;

import static org.junit.jupiter.api.Assertions.*;

import java.nio.file.Path;
import java.util.List;
import org.junit.jupiter.api.Test;

class DockerMachinesTest {
    private static DockerMachines machines(boolean clock) {
        return new DockerMachines("image", Path.of("work"), 3, 2, 2, 768, clock);
    }

    @Test
    void aCutDropsBothWaysWithEveryServerOfTheOtherMachine() {
        var others =
                machines(false).nodes().stream().filter(n -> n.machine() == 2).toList();
        assertEquals(
                "iptables -A INPUT -s 172.30.57.21 -j DROP && iptables -A OUTPUT -d 172.30.57.21 -j DROP"
                        + " && iptables -A INPUT -s 172.30.57.22 -j DROP && iptables -A OUTPUT -d 172.30.57.22 -j DROP",
                DockerMachines.cutScript(others));
    }

    @Test
    void theCommandNamesTheSecretsWithoutTheirValue() {
        var command = machines(false).runCommand(new Node(1, 2, ""));
        assertTrue(command.contains("LEGIO_CLUSTER_SECRET"));
        assertTrue(command.stream().noneMatch(a -> a.startsWith("LEGIO_CLUSTER_SECRET=")));
        assertTrue(command.contains("127.0.0.1:18012:8080"));
        assertTrue(command.stream().noneMatch(a -> a.startsWith("LD_PRELOAD")));
    }

    @Test
    void theClockFaultNeedsItsLibrary() {
        assertFalse(machines(false).supported().contains(Fault.Kind.CLOCK_SKEW));
        assertTrue(machines(true).supported().contains(Fault.Kind.CLOCK_SKEW));
        assertTrue(machines(true).runCommand(new Node(1, 1, "")).contains("LD_PRELOAD=/opt/faketime.so"));
        assertFalse(machines(true).supported().contains(Fault.Kind.DISK_FULL));
    }

    @Test
    void otherContainersAreNotMeasured() {
        assertEquals(
                List.of(new Sample(3, "vm1/2", 12.5, 512L << 20)),
                DockerMachines.parseStats(3, "postgres 1.00% 1GiB / 2GiB\nlegio-stress-1-2 12.50% 512MiB / 768MiB\n"));
    }
}

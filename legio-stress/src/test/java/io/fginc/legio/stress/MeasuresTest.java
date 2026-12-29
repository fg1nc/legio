package io.fginc.legio.stress;

import static org.junit.jupiter.api.Assertions.*;

import java.util.List;
import org.junit.jupiter.api.Test;

class MeasuresTest {
    @Test
    void percentilesAreWithinABucketOfTheTruth() {
        var latencies = new Latencies();
        for (int i = 1; i <= 100_000; i++) latencies.record(i);
        assertEquals(100_000, latencies.count());
        assertEquals(100_000, latencies.max());
        assertEquals(50_000, latencies.percentile(0.5), 50_000 * 0.07);
        assertEquals(99_000, latencies.percentile(0.99), 99_000 * 0.07);
        assertEquals(0, new Latencies().percentile(0.99));
    }

    @Test
    void everyValueFallsInTheBucketThatStartsBelowIt() {
        for (long v = 0; v < 1L << 40; v = v * 5 / 4 + 1) {
            int index = Latencies.index(v);
            assertTrue(Latencies.lower(index) <= v && v < Latencies.lower(index + 1), "value " + v);
        }
    }

    @Test
    void dockerStatsAndAddressesAreReadThroughTheNoiseOfVagrant() {
        String output = "==> vm1: warning\r\nlegio-1 12.34% 1.5GiB / 3.4GiB\r\nlegio-2 0.10% 512MiB / 3.4GiB\r\n";
        assertEquals(
                List.of(new Sample(7, "vm1/1", 12.34, 3L << 29), new Sample(7, "vm1/2", 0.10, 512L << 20)),
                VagrantMachines.parseStats(7, 1, output));
        assertEquals("172.20.1.9", VagrantMachines.address("Warning: 1.2.3.4 added\r\n172.20.1.9\r\n"));
        assertThrows(IllegalStateException.class, () -> VagrantMachines.address("nothing"));
    }

    @Test
    void theMixKeepsTheDefaultOfTheOperationsNotNamed() {
        var mix = Workload.mix(List.of("map.put=0", "map.get=5"));
        assertEquals(0, mix.get(Workload.Op.PUT));
        assertEquals(5, mix.get(Workload.Op.GET));
        assertEquals(Workload.Op.SET.weight, mix.get(Workload.Op.SET));
        assertThrows(IllegalArgumentException.class, () -> Workload.mix(List.of("nope=1")));
    }

    /** Vagrant wraps the message at a width of its own. */
    @Test
    void aMachineHeldByAnotherVagrantCommandIsRecognized() {
        assertTrue(VagrantMachines.locked("""
                An action 'read_state' was attempted on the machine 'vm2',
                but another process is already executing an action on the
                machine. Vagrant locks each machine for access by only one process at a time.
                """));
        assertFalse(VagrantMachines.locked("The VM is powered off."));
        assertFalse(VagrantMachines.locked(null));
    }

    @Test
    void aCrashOnHyperVCutsThePower() {
        assertTrue(VagrantMachines.hyperv(null, "Windows 11"));
        assertTrue(VagrantMachines.hyperv("hyperv", "Windows 11"));
        assertFalse(VagrantMachines.hyperv("virtualbox", "Windows 11"));
        assertFalse(VagrantMachines.hyperv(null, "Mac OS X"));
        assertTrue(VagrantMachines.turnOff(2).getLast().startsWith("Stop-VM -Name legio-stress-vm2 -TurnOff "));
    }
}

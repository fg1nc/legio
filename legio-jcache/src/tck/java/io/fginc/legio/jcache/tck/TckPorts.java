package io.fginc.legio.jcache.tck;

import io.fginc.legio.TestPorts;
import java.time.Duration;
import java.util.stream.IntStream;
import org.junit.platform.launcher.LauncherSession;
import org.junit.platform.launcher.LauncherSessionListener;

/**
 * Leases the ports of the run ({@link TestPorts}), so that the tests of other modules running at the
 * same time never draw them: the fixed ports the JSR-107 TCK binds for its loader, writer, listener
 * and expiry servers (a port another JVM holds is left to the TCK, which then binds a port the
 * system picks), and a block for the Legio nodes of the cache managers, which start at its first
 * port ({@code LEGIO_PORT}) and take the next free one.
 */
public final class TckPorts implements LauncherSessionListener {

    /** Cache managers alive at the same time, at most, in the TCK. */
    private static final int NODES = 16;

    @Override
    public void launcherSessionOpened(LauncherSession session) {
        TestPorts.hold(Duration.ofSeconds(30), 10000, 10001, 10005, 10011);
        int first = TestPorts.one();
        TestPorts.hold(Duration.ZERO, IntStream.range(first + 1, first + NODES).toArray());
        System.setProperty("LEGIO_PORT", Integer.toString(first));
    }
}

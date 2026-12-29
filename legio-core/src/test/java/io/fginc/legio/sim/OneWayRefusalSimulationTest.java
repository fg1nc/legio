package io.fginc.legio.sim;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.fginc.legio.internal.cluster.MemberRecord;
import io.fginc.legio.internal.cluster.MemberState;
import io.fginc.legio.internal.cluster.MembershipListener;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import org.junit.jupiter.api.Test;

/**
 * A member whose incoming connections are refused while it still reaches the others (a firewall rule
 * that rejects one way, an address translation that goes one way, a wrong public address): it is
 * suspected and refutes, but refusals alone do not remove it from the view over and over.
 */
class OneWayRefusalSimulationTest {

    /**
     * Before its first message to a node after a refusal, a member that pings that node only once per
     * round may let a refusal verdict through; after it, refusals never remove it again.
     */
    private static final Duration FIRST_CONTACT = Duration.ofSeconds(10);

    @Test
    void aMemberThatPingsUsWhileRefusingOurConnectionsIsNeverRemoved() {
        List<String> seen = new ArrayList<>();
        Seeds.check(sim -> {
            SimNode a = sim.start();
            SimNode b = sim.start();
            sim.awaitMembers(2, a, b);
            List<Change> heard = listen(sim, a, b.member().uuid());

            sim.network().refuse(a.host(), b.host());
            sim.runFor(Duration.ofMinutes(1));

            seen.add("seed " + sim.seed() + ": " + heard);
            assertEquals(0, count(heard, MemberState.DEAD), "a removed b: " + seen);
            assertTrue(count(heard, MemberState.SUSPECT) > 0, "a suspected b: " + seen);
            sim.awaitMembers(2, a, b);
        });
    }

    @Test
    void aMemberThatRefusesEveryIncomingConnectionStaysOnceItHasSpoken() {
        List<String> seen = new ArrayList<>();
        Seeds.check(sim -> {
            SimNode a = sim.start();
            SimNode b = sim.start();
            SimNode c = sim.start();
            sim.awaitMembers(3, a, b, c);
            Duration cutAt = sim.scheduler().elapsed();
            List<Change> heard = listen(sim, a, c.member().uuid());

            sim.network().refuse(a.host(), c.host());
            sim.network().refuse(b.host(), c.host());
            sim.runFor(Duration.ofMinutes(1));

            seen.add("seed " + sim.seed() + ": " + heard);
            assertTrue(
                    heard.stream()
                            .noneMatch(h -> h.state() == MemberState.DEAD
                                    && h.at().minus(cutAt).compareTo(FIRST_CONTACT) > 0),
                    "a removed c again after it had spoken: " + seen);
            assertTrue(count(heard, MemberState.DEAD) <= 2, "a removed c over and over: " + seen);
            sim.awaitMembers(3, a, b, c);
        });
    }

    /** The same cut when the firewall drops instead of rejecting: suspicions, refuted, never a removal. */
    @Test
    void aMemberWhoseIncomingRequestsAreDroppedIsNeverRemoved() {
        List<String> seen = new ArrayList<>();
        Seeds.check(sim -> {
            SimNode a = sim.start();
            SimNode b = sim.start();
            sim.awaitMembers(2, a, b);
            List<Change> heard = listen(sim, a, b.member().uuid());

            String from = a.host();
            sim.network().dropRequests((host, payload) -> host.equals(from));
            sim.runFor(Duration.ofMinutes(1));

            seen.add("seed " + sim.seed() + ": " + heard);
            assertEquals(0, count(heard, MemberState.DEAD), "a removed b: " + seen);
        });
    }

    /** One change of a member's state on a node, at a virtual time. */
    private record Change(Duration at, MemberState state, long incarnation) {
        @Override
        public String toString() {
            return at.toMillis() + " ms " + state + "/" + incarnation;
        }
    }

    /** The changes {@code node} hears about {@code uuid} from now on. */
    private static List<Change> listen(Simulation sim, SimNode node, String uuid) {
        List<Change> heard = new ArrayList<>();
        node.membership().addListener(new MembershipListener() {
            @Override
            public void memberChanged(MemberRecord record) {
                if (record.uuid().equals(uuid)) {
                    heard.add(new Change(sim.scheduler().elapsed(), record.state(), record.incarnation()));
                }
            }
        });
        return heard;
    }

    private static long count(List<Change> heard, MemberState state) {
        return heard.stream().filter(h -> h.state() == state).count();
    }
}

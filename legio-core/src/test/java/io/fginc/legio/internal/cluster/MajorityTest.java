package io.fginc.legio.internal.cluster;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.fginc.legio.Member;
import io.fginc.legio.internal.cluster.Majority.Reference;
import io.fginc.legio.internal.cluster.Majority.Side;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.Set;
import java.util.TreeSet;
import org.junit.jupiter.api.Test;

/** The reference of {@link Majority} on members that hear of each other in any order. */
class MajorityTest {

    /** A process and what it knows of the others. */
    private static final class Process {
        final Map<String, MemberRecord> known = new HashMap<>();
        final Majority majority;
        final String uuid;
        Side side = Side.SETTLING;

        Process(String uuid, long generation, boolean lite) {
            this.uuid = uuid;
            Member self = new Member(uuid, "host-" + uuid, 5701, lite);
            known.put(uuid, new MemberRecord(self, generation, 0, MemberState.ALIVE));
            majority = new Majority(self, () -> true, () -> List.copyOf(known.values()), this::publish);
        }

        private void publish(String value) {
            MemberRecord own = known.get(uuid);
            known.put(
                    uuid,
                    new MemberRecord(
                            own.member(),
                            own.generation(),
                            own.incarnation() + 1,
                            own.state(),
                            Map.of(Majority.KEY, value)));
        }

        void look() {
            side = majority.verdict().side();
        }

        /** Hears what {@code other} knows; its presence is first-hand, the others' deaths are this process's to declare. */
        void hear(Process other) {
            other.known.values().forEach(r -> {
                if (r.uuid().equals(uuid)) return;
                MemberRecord mine = known.get(r.uuid());
                MemberRecord heard =
                        r.state() == MemberState.DEAD && mine != null && mine.generation() == r.generation()
                                ? r.with(mine.state())
                                : r;
                if (mine == null || heard.supersedes(mine)) known.put(r.uuid(), heard);
            });
            MemberRecord first = other.known.get(other.uuid);
            if (first.state() == MemberState.ALIVE && known.get(other.uuid).generation() == first.generation()) {
                known.put(other.uuid, first);
            }
        }

        void loses(Process other) {
            known.computeIfPresent(other.uuid, (u, r) -> r.state() == MemberState.ALIVE ? r.with(MemberState.DEAD) : r);
        }
    }

    /**
     * Members lose and hear each other in any order, look at any time, and the cut moves before they agree.
     * Once every member knows which side it is on, one side at most may go on.
     */
    @Test
    void neverTwoSidesOnceTheCutIsKnownThenOneAgreementWhenTheyMeet() {
        int allowed = 0, cuts = 0;
        for (long seed = 1; seed <= 500; seed++) {
            Random random = new Random(seed);
            int size = 2 + random.nextInt(5);
            List<Process> members = new ArrayList<>();
            for (int i = 0; i < size; i++) members.add(new Process("m" + i, 1, false));
            meet(members);
            for (int cut = 0; cut < 12; cut++) {
                int[] side = new int[size];
                for (int i = 0; i < size; i++) side[i] = random.nextInt(3);
                for (int step = random.nextInt(60); step > 0; step--) {
                    int a = random.nextInt(size), b = random.nextInt(size);
                    if (a != b) exchange(members, side, a, b);
                    members.get(random.nextInt(size)).look();
                }
                if (random.nextBoolean()) continue; // the cut moves before everyone knows
                // hearsay about the other side goes round first, then every member finds it unreachable
                for (boolean same : new boolean[] {true, false}) {
                    for (int a = 0; a < size; a++) {
                        for (int b = 0; b < size; b++) {
                            if (a != b && (side[a] == side[b]) == same) exchange(members, side, a, b);
                        }
                    }
                }
                members.forEach(Process::look);
                Set<Integer> sides = new TreeSet<>();
                for (int i = 0; i < size; i++) if (members.get(i).side == Side.ALLOWED) sides.add(side[i]);
                assertTrue(sides.size() <= 1, "seed " + seed + ", cut " + cut + ": " + sides);
                allowed += sides.size();
                cuts++;
            }
            meet(members);
            for (Process p : members) assertEquals(Side.ALLOWED, p.side, "seed " + seed);
        }
        assertTrue(allowed > cuts / 4, allowed + " of " + cuts + " cuts left a side that may go on");
    }

    private static void exchange(List<Process> members, int[] side, int a, int b) {
        if (side[a] == side[b]) members.get(a).hear(members.get(b));
        else members.get(a).loses(members.get(b));
    }

    /** Everyone hears everyone, long enough to agree. */
    private static void meet(List<Process> members) {
        for (int round = 0; round < 12; round++) {
            for (Process p : members) {
                for (Process q : members) if (p != q) p.hear(q);
                p.look();
            }
        }
    }

    @Test
    void aMemberThatLeftNoLongerCounts() {
        var a = new Process("a", 1, false);
        var b = new Process("b", 1, false);
        meet(List.of(a, b));
        b.known.put("b", b.known.get("b").with(MemberState.LEFT));
        a.hear(b);
        a.look();
        assertEquals(Side.ALLOWED, a.side);
        a.known.remove("b"); // its tombstone is forgotten
        a.look();
        assertEquals(Side.ALLOWED, a.side);
    }

    @Test
    void aDeadMemberCountsUntilItsLaterProcessIsSeen() {
        var a = new Process("a", 1, false);
        var b = new Process("b", 1, false);
        meet(List.of(a, b));
        a.loses(b);
        a.look();
        assertEquals(Side.SUSPENDED, a.side);
        assertTrue(
                a.majority.current().reason().contains("host-b"),
                a.majority.current().reason());
        a.known.remove("b");
        a.look();
        assertEquals(Side.SUSPENDED, a.side);
        a.hear(new Process("b", 2, false));
        a.look();
        assertEquals(Side.ALLOWED, a.side);
    }

    @Test
    void liteMembersFollowWithoutCounting() {
        var a = new Process("a", 1, false);
        var lite = new Process("lite", 1, true);
        lite.look();
        assertEquals(Side.SETTLING, lite.side);
        meet(List.of(a, lite));
        assertEquals(Side.ALLOWED, lite.side);
        assertTrue(lite.known.get("lite").attributes().isEmpty());
        lite.loses(a);
        lite.look();
        assertEquals(Side.SUSPENDED, lite.side);
        a.loses(lite);
        a.look();
        assertEquals(Side.ALLOWED, a.side);
    }

    @Test
    void anUnreadableReferenceIsIgnored() {
        var written = new Reference(3, false, Set.of("b.2", "a.1"), Set.of("a.1"));
        assertEquals(written, Reference.decode(written.encode()));
        for (String wrong : new String[] {
            null,
            "",
            "1",
            "x::a.1",
            "0::a.1",
            "1::",
            "1:a.1:b.1:c",
            "1::a.1,a.1",
            Long.MAX_VALUE + "::a.1",
            "1::a",
            "1::a.é"
        }) {
            assertNull(Reference.decode(wrong), wrong);
        }
    }
}

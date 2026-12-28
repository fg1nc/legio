package io.fginc.legio.internal.cluster;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.fginc.legio.Member;
import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import org.junit.jupiter.api.Test;

class MemberTableTest {

    private final Member self = new Member("self", "10.0.0.1", 5701, false);
    private final Member other = new Member("other", "10.0.0.2", 5701, false);
    private final MemberTable table = new MemberTable(self, 0, 0);

    private MemberRecord record(Member m, long incarnation, MemberState state) {
        return new MemberRecord(m, incarnation, state);
    }

    @Test
    void aHigherIncarnationWinsThenTheWorseState() {
        assertTrue(record(other, 1, MemberState.ALIVE).supersedes(record(other, 0, MemberState.DEAD)));
        assertTrue(record(other, 0, MemberState.SUSPECT).supersedes(record(other, 0, MemberState.ALIVE)));
        assertTrue(record(other, 0, MemberState.DEAD).supersedes(record(other, 0, MemberState.SUSPECT)));
        assertFalse(record(other, 0, MemberState.ALIVE).supersedes(record(other, 0, MemberState.SUSPECT)));
        assertFalse(record(other, 0, MemberState.DEAD).supersedes(record(other, 1, MemberState.ALIVE)));
        assertFalse(record(other, 0, MemberState.ALIVE).supersedes(record(other, 0, MemberState.ALIVE)));
    }

    @Test
    void leftIsFinalWithinAGeneration() {
        assertFalse(record(other, 9, MemberState.ALIVE).supersedes(record(other, 0, MemberState.LEFT)));
        assertTrue(new MemberRecord(other, 2, 0, MemberState.ALIVE)
                .supersedes(new MemberRecord(other, 1, 7, MemberState.LEFT)));
    }

    @Test
    void aLaterGenerationWinsWhateverTheIncarnation() {
        MemberRecord restarted = new MemberRecord(other, 2, 0, MemberState.ALIVE);
        MemberRecord earlier = new MemberRecord(other, 1, 9, MemberState.SUSPECT);
        assertTrue(restarted.supersedes(earlier));
        assertFalse(earlier.supersedes(restarted));
        assertTrue(restarted.isRestartOf(earlier));
    }

    @Test
    void aCountedMemberHeardWithALaterGenerationRestarted() {
        table.merge(new MemberRecord(other, 1, 0, MemberState.ALIVE), 0);
        MemberRecord restarted = new MemberRecord(other, 2, 0, MemberState.ALIVE);
        assertTrue(table.isRestart(restarted));
        assertEquals(Optional.of(restarted), table.merge(restarted, 1));
        assertFalse(table.isRestart(restarted));

        table.merge(new MemberRecord(other, 2, 0, MemberState.LEFT), 2);
        MemberRecord back = new MemberRecord(other, 3, 0, MemberState.ALIVE);
        assertFalse(table.isRestart(back), "a member that left joins again: not a restart of a counted member");
        assertEquals(Optional.of(back), table.merge(back, 3));
    }

    @Test
    void aNodeThatHearsOfALaterGenerationOfItselfTakesTheNextOne() {
        Optional<MemberRecord> change = table.merge(new MemberRecord(self, 5, 3, MemberState.DEAD), 0);
        assertEquals(Optional.of(new MemberRecord(self, 6, 0, MemberState.ALIVE)), change);
        assertEquals(Optional.empty(), table.merge(new MemberRecord(self, 5, 9, MemberState.SUSPECT), 1));
    }

    @Test
    void everyOrderOfTheSameRecordsEndsInTheSameState() {
        List<MemberRecord> heard = List.of(
                record(other, 0, MemberState.ALIVE),
                record(other, 0, MemberState.SUSPECT),
                record(other, 2, MemberState.ALIVE),
                record(other, 1, MemberState.SUSPECT),
                record(other, 2, MemberState.SUSPECT));
        MemberTable forward = new MemberTable(self, 0, 0);
        heard.forEach(r -> forward.merge(r, 0));
        MemberTable backward = new MemberTable(self, 0, 0);
        heard.reversed().forEach(r -> backward.merge(r, 0));
        assertEquals(forward.get("other"), backward.get("other"));
        assertEquals(Optional.of(record(other, 2, MemberState.SUSPECT)), forward.get("other"));
    }

    @Test
    void aDeathNoticeAboutACountedMemberOnlyMakesItASuspect() {
        table.merge(record(other, 0, MemberState.ALIVE), 0);
        assertEquals(
                Optional.of(record(other, 0, MemberState.SUSPECT)),
                table.merge(record(other, 0, MemberState.DEAD), 10));
        assertEquals(
                Optional.empty(),
                table.merge(record(other, 0, MemberState.DEAD), 20),
                "the suspicion timer keeps running");
        assertEquals(List.of(record(other, 0, MemberState.SUSPECT)), table.suspectsOlderThan(110, 100));
        assertEquals(
                Optional.of(record(other, 1, MemberState.ALIVE)), table.merge(record(other, 1, MemberState.ALIVE), 30));
    }

    @Test
    void anotherProcessAtAKnownAddressReplacesTheEarlierOne() {
        Member restarted = new Member("restarted", other.host(), other.port(), false);
        table.merge(record(other, 3, MemberState.ALIVE), 0);
        assertEquals(
                List.of(record(other, 3, MemberState.DEAD)),
                table.claimAddress(record(restarted, 0, MemberState.ALIVE), 0));
        table.merge(record(restarted, 0, MemberState.ALIVE), 0);
        assertEquals(new ClusterView(List.of(self, restarted)), table.view());
    }

    @Test
    void anotherUuidAtThisNodesAddressIsAnEarlierProcessOfIt() {
        Member earlier = new Member("earlier", self.host(), self.port(), false);
        assertEquals(Optional.empty(), table.merge(record(earlier, 0, MemberState.ALIVE), 0));
        assertEquals(Optional.of(record(earlier, 0, MemberState.DEAD)), table.get("earlier"));
    }

    @Test
    void anAccusationOfThisNodeIsRefutedWithAHigherIncarnation() {
        Optional<MemberRecord> refutation = table.merge(record(self, 0, MemberState.SUSPECT), 0);
        assertEquals(Optional.of(record(self, 1, MemberState.ALIVE)), refutation);
        assertEquals(
                Optional.of(record(self, 4, MemberState.ALIVE)), table.merge(record(self, 3, MemberState.DEAD), 0));
        assertEquals(Optional.empty(), table.merge(record(self, 2, MemberState.SUSPECT), 0), "older accusation");
    }

    @Test
    void theViewCountsAliveAndSuspectMembers() {
        Member third = new Member("third", "10.0.0.3", 5701, false);
        table.merge(record(other, 0, MemberState.SUSPECT), 0);
        table.merge(record(third, 0, MemberState.DEAD), 0);
        assertEquals(new ClusterView(List.of(self, other)), table.view());
        assertEquals(2, table.counted());
    }

    @Test
    void aTombstoneOfAnUnknownMemberIsKeptButIsNoChange() {
        assertEquals(Optional.empty(), table.merge(record(other, 0, MemberState.DEAD), 0));
        assertEquals(Optional.empty(), table.merge(record(other, 0, MemberState.ALIVE), 0), "stale alive stays dead");
    }

    @Test
    void tombstonesAreForgottenAfterTheRetention() {
        table.merge(record(other, 0, MemberState.ALIVE), 0);
        table.put(record(other, 0, MemberState.DEAD), 100);
        table.purge(150, 100);
        assertTrue(table.get("other").isPresent());
        table.purge(200, 100);
        assertFalse(table.get("other").isPresent());
    }

    @Test
    void twoMembersGossipingATombstoneBothForgetIt() {
        Member peer = new Member("peer", "10.0.0.3", 5701, false);
        MemberTable mine = new MemberTable(self, 0, 0);
        MemberTable theirs = new MemberTable(peer, 0, 0);
        mine.merge(record(other, 0, MemberState.LEFT), 0);
        theirs.merge(record(other, 0, MemberState.LEFT), 5);
        for (long now = 6; now <= 400; now++) {
            mine.purge(now, 100);
            theirs.purge(now, 100);
            long at = now;
            theirs.all().forEach(r -> mine.merge(r, at));
            mine.all().forEach(r -> theirs.merge(r, at));
        }
        assertFalse(mine.get("other").isPresent(), "the tombstone came back from the peer");
        assertFalse(theirs.get("other").isPresent(), "the tombstone came back from the peer");
    }

    @Test
    void aForgottenTombstoneStillLetsTheMemberBackIn() {
        table.merge(record(other, 0, MemberState.DEAD), 0);
        table.purge(100, 100);
        assertEquals(Optional.empty(), table.merge(record(other, 0, MemberState.DEAD), 101));
        assertFalse(table.get("other").isPresent(), "the forgotten tombstone came back");
        MemberRecord back = record(other, 0, MemberState.ALIVE);
        assertEquals(Optional.of(back), table.merge(back, 102), "a member cut off never heard of its death");
    }

    @Test
    void suspectsExpireAfterTheTimeoutFromTheirLastChange() {
        table.merge(record(other, 0, MemberState.SUSPECT), 1000);
        assertEquals(List.of(), table.suspectsOlderThan(1999, 1000));
        assertEquals(List.of(record(other, 0, MemberState.SUSPECT)), table.suspectsOlderThan(2000, 1000));
    }

    @Test
    void theViewIdNamesTheMemberSetWhateverTheOrder() {
        ClusterView ab = new ClusterView(List.of(self, other));
        ClusterView ba = new ClusterView(List.of(other, self));
        assertEquals(ab, ba);
        assertEquals(ab.id(), ba.id());
        assertFalse(ab.id() == ab.without("other").id());
    }

    @Test
    void publishedAttributesTakeAHigherIncarnationAndSurviveARefutation() {
        MemberRecord published =
                table.publish(Map.of("http.url", "http://10.0.0.1:8080/"), 0).orElseThrow();
        assertEquals(1, published.incarnation());
        assertEquals(Optional.empty(), table.publish(Map.of("http.url", "http://10.0.0.1:8080/"), 0), "unchanged");

        MemberRecord refuted =
                table.merge(record(self, 1, MemberState.SUSPECT), 0).orElseThrow();
        assertEquals(2, refuted.incarnation());
        assertEquals(Map.of("http.url", "http://10.0.0.1:8080/"), refuted.attributes());
    }

    @Test
    void newerAttributesReplaceOlderOnesElsewhere() {
        MemberTable elsewhere = new MemberTable(other, 0, 0);
        elsewhere.merge(record(self, 0, MemberState.ALIVE), 0);
        MemberRecord v1 = table.publish(Map.of("role", "a"), 0).orElseThrow();
        MemberRecord v2 = table.publish(Map.of("role", "b"), 0).orElseThrow();
        elsewhere.merge(v2, 0);
        assertEquals(Optional.empty(), elsewhere.merge(v1, 0), "an older set arriving late is ignored");
        assertEquals(Map.of("role", "b"), elsewhere.get("self").orElseThrow().attributes());
    }

    @Test
    void aLeftMemberPublishesNothing() {
        table.put(table.self().with(MemberState.LEFT), 0);
        assertEquals(Optional.empty(), table.publish(Map.of("role", "a"), 0));
    }

    @Test
    void attributesTravelOnTheWire() throws IOException {
        MemberRecord sent = new MemberRecord(self, 7, 3, MemberState.SUSPECT, Map.of("b", "2", "a", "é ✓"));
        ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        MemberRecord.write(new DataOutputStream(bytes), sent);
        MemberRecord received = MemberRecord.read(new DataInputStream(new ByteArrayInputStream(bytes.toByteArray())));
        assertEquals(sent, received);
        assertEquals(List.of("a", "b"), List.copyOf(received.attributes().keySet()));
    }

    @Test
    void attributeLimitsAreChecked() {
        assertThrows(IllegalArgumentException.class, () -> MemberRecord.checkAttribute(" ", "x"));
        assertThrows(IllegalArgumentException.class, () -> MemberRecord.checkAttribute("k".repeat(129), "x"));
        assertThrows(IllegalArgumentException.class, () -> MemberRecord.checkAttribute("k", "v".repeat(1025)));
        MemberRecord.checkAttribute("k", null);
    }

    @Test
    void aRecordAtTheLargestIncarnationOrGenerationIsIgnored() {
        MemberRecord before = table.self();
        assertEquals(
                Optional.empty(),
                table.merge(new MemberRecord(self, before.generation(), Long.MAX_VALUE, MemberState.SUSPECT), 1));
        assertEquals(Optional.empty(), table.merge(new MemberRecord(self, Long.MAX_VALUE, 0, MemberState.ALIVE), 1));
        assertEquals(before, table.self());
        assertEquals(Optional.empty(), table.merge(new MemberRecord(other, 0, Long.MAX_VALUE, MemberState.DEAD), 1));
        assertEquals(Optional.empty(), table.get("other"));
    }
}

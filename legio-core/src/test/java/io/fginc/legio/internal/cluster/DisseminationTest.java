package io.fginc.legio.internal.cluster;

import static org.junit.jupiter.api.Assertions.assertEquals;

import io.fginc.legio.Member;
import java.util.List;
import org.junit.jupiter.api.Test;

class DisseminationTest {

    private static MemberRecord alive(String uuid, long incarnation) {
        return new MemberRecord(new Member(uuid, "10.0.0.1", 5701, false), incarnation, MemberState.ALIVE);
    }

    @Test
    void eachRecordIsSentMultiplierTimesLogOfTheClusterSize() {
        Dissemination d = new Dissemination(3);
        assertEquals(3, d.transmissions(1));
        assertEquals(6, d.transmissions(3));
        assertEquals(12, d.transmissions(10));
        d.add(alive("a", 0));
        for (int i = 0; i < 6; i++) {
            assertEquals(1, d.take(8, 3).size());
        }
        assertEquals(0, d.size());
        assertEquals(List.of(), d.take(8, 3));
    }

    @Test
    void theLeastSentRecordsGoFirst() {
        Dissemination d = new Dissemination(4);
        d.add(alive("old", 0));
        d.take(1, 10);
        d.add(alive("fresh", 0));
        assertEquals(List.of(alive("fresh", 0)), d.take(1, 10));
    }

    @Test
    void aNewerRecordReplacesThePendingOneAndIsSentAfresh() {
        Dissemination d = new Dissemination(1);
        d.add(alive("a", 0));
        d.add(alive("a", 1));
        assertEquals(List.of(alive("a", 1)), d.take(8, 1));
        assertEquals(0, d.size());
    }

    @Test
    void aMessageCarriesAtMostMaxRecords() {
        Dissemination d = new Dissemination(4);
        for (int i = 0; i < 20; i++) {
            d.add(alive("m" + i, 0));
        }
        assertEquals(16, d.take(16, 20).size());
    }
}

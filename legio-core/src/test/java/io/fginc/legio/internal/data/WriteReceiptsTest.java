package io.fginc.legio.internal.data;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import io.fginc.legio.internal.data.DataMessages.Writer;
import io.fginc.legio.internal.data.WriteReceipts.Applied;
import io.fginc.legio.internal.data.WriteReceipts.Attempt;
import io.fginc.legio.internal.data.WriteReceipts.Lookup;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.Arrays;
import org.junit.jupiter.api.Test;

class WriteReceiptsTest {

    private static final Writer CALLER = new Writer("caller", 1);
    private static final long RETENTION = 60_000;

    private static Attempt first(long sentAt) {
        return Attempt.of(CALLER, sentAt, Long.MAX_VALUE);
    }

    private static Attempt resent(long lostAt) {
        return Attempt.of(CALLER, lostAt + 100, lostAt);
    }

    private static byte[] key(int i) {
        return ByteBuffer.allocate(4).putInt(i).array();
    }

    @Test
    void anAttemptSentAgainGetsTheAnswerOfTheOneThatApplied() {
        var receipts = new WriteReceipts(RETENTION);
        assertEquals(Lookup.NEW, receipts.lookup(first(10), null));
        receipts.remember(first(10).receipt(false, true), null, 0);
        assertEquals(new Applied(true), receipts.lookup(resent(10), null));
        assertEquals(new Applied(true), receipts.lookup(first(10), null), "a late original changes nothing either");
        assertEquals(Lookup.NEW, receipts.lookup(first(11), null));
        assertEquals(Lookup.NEW, receipts.lookup(Attempt.of(new Writer("caller", 2), 10, Long.MAX_VALUE), null));
    }

    @Test
    void aForgottenWriteIsUnknownNeverNew() {
        var receipts = new WriteReceipts(RETENTION);
        receipts.remember(resent(1).receipt(false, false), null, 0);
        for (int i = 0; i < WriteReceipts.CAPACITY; i++) {
            receipts.remember(first(1_000 + i).receipt(false, false), null, 0);
        }
        assertEquals(WriteReceipts.CAPACITY, receipts.size());
        assertEquals(Lookup.UNKNOWN, receipts.lookup(first(1), null), "a late original");
        assertEquals(Lookup.UNKNOWN, receipts.lookup(resent(1), null), "an attempt sent again");
        assertEquals(Lookup.NEW, receipts.lookup(first(5_000), null), "a later attempt of the same writer");
        assertEquals(Lookup.NEW, receipts.lookup(Attempt.of(new Writer("other", 1), 1, 1), null));
    }

    @Test
    void writesPastTheirRetentionAreForgotten() {
        var receipts = new WriteReceipts(RETENTION);
        receipts.remember(first(1).receipt(false, false), null, 0);
        receipts.expire(RETENTION - 1);
        assertEquals(new Applied(false), receipts.lookup(resent(1), null));
        receipts.expire(RETENTION);
        assertEquals(0, receipts.size());
        assertEquals(Lookup.UNKNOWN, receipts.lookup(resent(1), null));
    }

    @Test
    void aBatchNamesEachKeyAndNeverForgetsItsOwnPrefix() {
        var receipts = new WriteReceipts(RETENTION);
        int keys = WriteReceipts.CAPACITY + 10;
        for (int i = 0; i < keys; i++) {
            assertEquals(Lookup.NEW, receipts.lookup(first(7), key(i)));
            receipts.remember(first(7).receipt(true, true), key(i), 0);
        }
        assertEquals(new Applied(true), receipts.lookup(resent(7), key(0)));
        assertEquals(new Applied(true), receipts.lookup(resent(7), key(keys - 1)));
        assertEquals(Lookup.NEW, receipts.lookup(resent(7), key(keys)), "a key the primary had not reached");
    }

    @Test
    void aBatchTooLargeToRememberLeavesItsKeysUnknown() {
        var receipts = new WriteReceipts(RETENTION);
        byte[] big = new byte[WriteReceipts.MAX_WRITE_KEY_BYTES / 2 + 1];
        receipts.remember(first(3).receipt(true, true), big, 0);
        byte[] other = big.clone();
        other[0] = 1;
        receipts.remember(first(3).receipt(true, true), other, 0);
        assertEquals(Lookup.UNKNOWN, receipts.lookup(resent(3), big));
        assertEquals(Lookup.UNKNOWN, receipts.lookup(resent(3), key(1)));
    }

    @Test
    void aCopyBackFromDiskKnowsNothingOfTheWritesBeforeItsRestart() {
        var receipts = new WriteReceipts(RETENTION);
        receipts.knownSince(100);
        assertEquals(Lookup.UNKNOWN, receipts.lookup(resent(99), null), "may have run before the restart");
        assertEquals(Lookup.NEW, receipts.lookup(first(99), null), "a first attempt never ran");
        assertEquals(Lookup.NEW, receipts.lookup(resent(100), null));
    }

    @Test
    void aNewCopyTakesTheRecordOfTheCopyItComesFrom() throws IOException {
        var source = new WriteReceipts(RETENTION);
        source.remember(first(1).receipt(false, true), null, 0);
        source.remember(first(2).receipt(true, false), key(1), 0);
        for (int i = 0; i < WriteReceipts.CAPACITY; i++) {
            source.remember(
                    Attempt.of(new Writer("busy", 1), 10 + i, Long.MAX_VALUE).receipt(false, false), null, 0);
        }
        source.remember(first(3).receipt(false, false), null, 0); // writes 1 and 2 forgotten
        source.remember(first(4).receipt(true, true), new byte[WriteReceipts.MAX_WRITE_KEY_BYTES + 1], 0);

        var copy = new WriteReceipts(RETENTION);
        copy.adopt(source.export(), 5, true);
        assertEquals(Lookup.UNKNOWN, copy.lookup(resent(1), null));
        assertEquals(Lookup.UNKNOWN, copy.lookup(resent(2), key(1)));
        assertEquals(new Applied(false), copy.lookup(resent(3), null));
        assertEquals(Lookup.UNKNOWN, copy.lookup(resent(4), key(1)), "the keys of write 4 overflowed");
        assertEquals(Lookup.NEW, copy.lookup(first(5), null));
        assertEquals(Arrays.toString(source.export()), Arrays.toString(copy.export()));
    }

    @Test
    void togetherTwoCopiesKnowWhatEitherKnew() throws IOException {
        var restarted = new WriteReceipts(RETENTION);
        restarted.knownSince(100);
        var live = new WriteReceipts(RETENTION);
        live.remember(resent(50).receipt(false, true), null, 0);
        restarted.adopt(live.export(), 0, true);
        assertEquals(new Applied(true), restarted.lookup(resent(50), null));
        assertEquals(Lookup.NEW, restarted.lookup(resent(60), null), "the live copy saw every write");

        var fresh = new WriteReceipts(RETENTION);
        var back = new WriteReceipts(RETENTION);
        back.knownSince(100);
        fresh.adopt(back.export(), 0, true);
        assertEquals(Lookup.UNKNOWN, fresh.lookup(resent(60), null), "an empty copy adds nothing");
    }

    @Test
    void aPartialCopyCannotConfirmOrReplayAnAttemptOrInvalidateAConfirmedKey() throws IOException {
        var source = new WriteReceipts(RETENTION);
        source.remember(first(1).receipt(false, false), null, 0);
        source.remember(first(2).receipt(true, true), key(1), 0);
        source.remember(first(2).receipt(true, false), key(2), 0);
        var copy = new WriteReceipts(RETENTION);
        copy.remember(first(2).receipt(true, true), key(1), 0);
        copy.adopt(source.export(), 1, false);
        assertEquals(Lookup.UNKNOWN, copy.lookup(resent(1), null));
        assertEquals(Lookup.UNKNOWN, copy.lookup(first(1), null));
        assertEquals(new Applied(true), copy.lookup(resent(2), key(1)));
        assertEquals(Lookup.UNKNOWN, copy.lookup(resent(2), key(2)));
        assertEquals(Lookup.NEW, copy.lookup(resent(2), key(3)));

        var forwarded = new WriteReceipts(RETENTION);
        forwarded.adopt(copy.export(), 2, true);
        assertEquals(Lookup.UNKNOWN, forwarded.lookup(resent(1), null));
        assertEquals(Lookup.UNKNOWN, forwarded.lookup(resent(2), key(2)));

        forwarded.adopt(source.export(), 3, true);
        forwarded.adopt(copy.export(), 4, true);
        assertEquals(new Applied(false), forwarded.lookup(resent(1), null));
        assertEquals(new Applied(false), forwarded.lookup(resent(2), key(2)));
        assertEquals(Lookup.UNKNOWN, forwarded.lookup(resent(2), key(3)));

        copy.adopt(source.export(), 3, true);
        copy.adopt(source.export(), 4, false);
        assertEquals(new Applied(false), copy.lookup(resent(1), null));
        assertEquals(new Applied(true), copy.lookup(resent(2), key(1)));
        assertEquals(new Applied(false), copy.lookup(resent(2), key(2)));
    }

    @Test
    void aDamagedRecordIsRefused() {
        var receipts = new WriteReceipts(RETENTION);
        receipts.remember(first(1).receipt(false, true), null, 0);
        byte[] exported = receipts.export();
        assertThrows(IOException.class, () -> new WriteReceipts(RETENTION).adopt(Arrays.copyOf(exported, 20), 0, true));
        byte[] huge = exported.clone();
        huge[19] = 0x7f; // number of writers far beyond the bytes left
        assertThrows(IOException.class, () -> new WriteReceipts(RETENTION).adopt(huge, 0, true));
    }
}

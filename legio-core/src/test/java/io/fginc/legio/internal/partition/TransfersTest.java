package io.fginc.legio.internal.partition;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.fginc.legio.internal.time.ThreadScheduler;
import io.fginc.legio.spi.EntryVersion;
import io.fginc.legio.spi.StoredEntry;
import io.fginc.legio.spi.Versioned;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

class TransfersTest {

    private final ThreadScheduler scheduler = new ThreadScheduler();

    @AfterEach
    void stop() {
        scheduler.close();
    }

    private static List<StoredEntry> entries(int count, int valueBytes) {
        List<StoredEntry> entries = new ArrayList<>();
        for (int i = 0; i < count; i++) {
            byte[] key = ("k" + i).getBytes();
            entries.add(new StoredEntry("m", key, new Versioned(new byte[valueBytes], i + 1, "w")));
        }
        return entries;
    }

    @Test
    void aLargeCopyIsServedInChunksOfAtMostAMebibyte() {
        List<StoredEntry> all = entries(3_000, 1_000); // about 3 MB
        Transfers transfers = new Transfers(scheduler, Duration.ofHours(1));
        transfers.open(
                7,
                3,
                Transfers.Snapshot.of(
                        all,
                        Map.of(),
                        List.of(
                                new Handover.Payload(new byte[] {1}, false),
                                new Handover.Payload(new byte[] {2}, true))));
        List<StoredEntry> received = new ArrayList<>();
        int seq = 0;
        Transfers.Chunk chunk;
        do {
            chunk = transfers.chunk(7, 3, seq);
            long bytes = chunk.entries().stream()
                    .mapToLong(e -> Transfers.size(EntryVersion.of(e)))
                    .sum();
            assertTrue(bytes <= Transfers.CHUNK_BYTES, "chunk " + seq + " has " + bytes + " bytes");
            assertEquals(seq == 0 ? 2 : chunk.last() ? 1 : 0, chunk.handover().size(), "repeat only receipts");
            if (chunk.last()) assertEquals(2, chunk.handover().getFirst()[0]);
            received.addAll(chunk.entries());
            seq++;
        } while (!chunk.last());
        assertTrue(seq >= 3, seq + " chunks");
        assertEquals(all, received);
    }

    @Test
    void theLastChunkServedCanBeAskedAgainButNoOther() {
        List<StoredEntry> all = entries(3_000, 1_000);
        Transfers transfers = new Transfers(scheduler, Duration.ofHours(1));
        transfers.open(1, 0, Transfers.Snapshot.of(all, Map.of(), List.of()));
        Transfers.Chunk first = transfers.chunk(1, 0, 0);
        assertEquals(first.entries(), transfers.chunk(1, 0, 0).entries(), "an answer lost: the same chunk again");
        assertNull(transfers.chunk(1, 0, 5), "out of order");
        assertNull(transfers.chunk(1, 1, 1), "another partition");
        assertNull(transfers.chunk(2, 0, 0), "an unknown transfer");
        assertFalse(transfers.chunk(1, 0, 1).last());
    }

    @Test
    void anEmptyCopyIsOneEmptyLastChunk() {
        Transfers transfers = new Transfers(scheduler, Duration.ofHours(1));
        transfers.open(1, 0, Transfers.Snapshot.of(List.of(), Map.of(), List.of()));
        Transfers.Chunk chunk = transfers.chunk(1, 0, 0);
        assertTrue(chunk.last());
        assertTrue(chunk.entries().isEmpty());
    }

    @Test
    void anIdleTransferIsForgotten() throws InterruptedException {
        Transfers transfers = new Transfers(scheduler, Duration.ofMillis(50));
        transfers.open(1, 0, Transfers.Snapshot.of(entries(10, 10), Map.of(), List.of()));
        for (int i = 0; i < 100 && transfers.open() > 0; i++) {
            Thread.sleep(50);
        }
        assertEquals(0, transfers.open());
        assertNull(transfers.chunk(1, 0, 0));
    }

    private static List<EntryVersion> versions(List<StoredEntry> entries) {
        return entries.stream()
                .map(e -> {
                    EntryVersion v = EntryVersion.of(e);
                    return new EntryVersion(
                            v.map(),
                            v.key(),
                            v.timestamp(),
                            v.writer(),
                            v.expiry(),
                            v.removed(),
                            v.length(),
                            sha256(e.value().value()));
                })
                .toList();
    }

    private static byte[] sha256(byte[] bytes) {
        try {
            return java.security.MessageDigest.getInstance("SHA-256").digest(bytes);
        } catch (java.security.NoSuchAlgorithmException e) {
            throw new IllegalStateException(e);
        }
    }

    @Test
    void onlyTheRangesThatDifferAreSent() {
        List<StoredEntry> all = entries(2_000, 10);
        List<StoredEntry> other = new ArrayList<>(all);
        StoredEntry changed = other.remove(17);
        other.add(17, new StoredEntry(changed.map(), changed.key(), new Versioned(new byte[] {9}, 99_999, "w")));
        List<EntryVersion> mine = versions(all);
        List<EntryVersion> differing = Transfers.differing(mine, Transfers.leaves(versions(other)));
        assertTrue(differing.contains(mine.get(17)));
        assertTrue(differing.size() < all.size() / 10, differing.size() + " of " + all.size() + " sent");
        assertEquals(mine, Transfers.differing(mine, Transfers.leaves(List.of())), "everything to an empty copy");
    }

    @Test
    void aChunkReadsTheCurrentValuesOfItsEntriesOnly() {
        List<StoredEntry> all = entries(3_000, 1_000);
        List<Integer> read = new ArrayList<>();
        Transfers.Snapshot snapshot = new Transfers.Snapshot(
                versions(all),
                part -> {
                    read.add(part.size());
                    return part.stream()
                            .map(v -> v.key()[1] == '7'
                                    ? null
                                    : all.get(Integer.parseInt(new String(v.key(), 1, v.key().length - 1))))
                            .toList();
                },
                Map.of(),
                List.of());
        Transfers transfers = new Transfers(scheduler, Duration.ofHours(1));
        assertTrue(transfers.open(1, 0, snapshot));
        Transfers.Chunk chunk = transfers.chunk(1, 0, 0);
        assertEquals(1, read.size(), "one read per chunk, none when the transfer opens");
        assertTrue(read.getFirst() < all.size() / 2);
        assertTrue(chunk.entries().stream().noneMatch(e -> e.key()[1] == '7'), "an entry gone is skipped");
    }

    @Test
    void aMemberServesABoundedNumberOfTransfers() {
        Transfers transfers = new Transfers(scheduler, Duration.ofHours(1));
        for (int i = 0; i < Transfers.MAX_SERVED; i++) {
            assertTrue(transfers.open(i, 0, Transfers.Snapshot.of(List.of(), Map.of(), List.of())));
        }
        assertTrue(transfers.full());
        assertFalse(transfers.open(99, 0, Transfers.Snapshot.of(List.of(), Map.of(), List.of())));
    }
}

package io.fginc.legio.stream.api;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.fginc.legio.LegioConfig;
import io.fginc.legio.LegioMap;
import io.fginc.legio.LegioNode;
import io.fginc.legio.Member;
import io.fginc.legio.ReliableTopic;
import io.fginc.legio.TaskContext;
import io.fginc.legio.TestMember;
import io.fginc.legio.TestPorts;
import io.fginc.legio.files.api.LegioFiles;
import java.io.ByteArrayOutputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.attribute.FileTime;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.UUID;
import java.util.stream.IntStream;
import java.util.stream.Stream;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/**
 * The topic and file connectors of streams, driven directly through {@link StreamSource} and
 * {@link StreamSink} as the stream runtime drives them, on two real nodes in this JVM.
 */
class StreamConnectorsTest {

    private static final Duration WAIT = Duration.ofMillis(50);
    private static final List<LegioNode> STARTED = new ArrayList<>();
    private static LegioNode a;
    private static LegioNode b;

    @TempDir
    Path dir;

    private final String run = UUID.randomUUID().toString().substring(0, 8);

    @BeforeAll
    static void startCluster() throws InterruptedException {
        String cluster = "stream-io-" + UUID.randomUUID();
        int[] ports = TestPorts.free(2);
        a = start(cluster, ports[0], ports);
        b = start(cluster, ports[1], ports);
        long deadline = System.nanoTime() + Duration.ofSeconds(20).toNanos();
        while (!(a.isReady()
                && b.isReady()
                && a.members().size() == 2
                && b.members().size() == 2)) {
            if (System.nanoTime() > deadline) {
                throw new AssertionError("no cluster of 2");
            }
            Thread.sleep(20);
        }
    }

    @AfterAll
    static void stopCluster() {
        STARTED.forEach(l -> TestMember.node(l).crash());
    }

    // --- topic source ---

    @Test
    void aTopicIsOneSplitReadFromItsOldestMessage() throws Exception {
        String name = "orders-" + run;
        ReliableTopic<String> topic = a.memberTopic(name, 100);
        for (int i = 0; i < 5; i++) {
            topic.publish("m" + i);
        }
        TopicStreamSource<String> source = TopicStreamSource.of(name, 100);

        List<TopicStreamSource.Log> splits = source.splits(task(a));
        assertEquals(1, splits.size());
        assertEquals(name, splits.get(0).id());
        try (var reader = source.open(splits.get(0), null, task(b))) {
            assertEquals(List.of("m0", "m1", "m2", "m3", "m4"), drain(reader));
            assertEquals(5, position(reader.position()));
        }
    }

    @Test
    void aTopicReaderReopenedAtItsPositionNeitherLosesNorRepeats() throws Exception {
        String name = "resume-" + run;
        ReliableTopic<Integer> topic = a.memberTopic(name, 1000);
        IntStream.range(0, 10).forEach(topic::publish);
        TopicStreamSource<Integer> source = TopicStreamSource.of(name, 1000);
        TopicStreamSource.Log split = source.splits(task(a)).get(0);

        List<Integer> read = new ArrayList<>();
        byte[] kept;
        try (var reader = source.open(split, null, task(a))) {
            read.addAll(drain(reader));
            kept = reader.position();
            IntStream.range(10, 15).forEach(topic::publish);
            drain(reader); // read on, but the member dies before the next checkpoint
        }
        IntStream.range(15, 20).forEach(topic::publish);
        try (var reader = source.open(split, kept, task(b))) {
            read.addAll(drain(reader));
        }
        assertEquals(IntStream.range(0, 20).boxed().toList(), read);
    }

    @Test
    void fromNewestSkipsTheMessagesAlreadyThere() throws Exception {
        String name = "newest-" + run;
        ReliableTopic<String> topic = a.memberTopic(name, 10);
        topic.publish("old");
        TopicStreamSource<String> source =
                TopicStreamSource.<String>of(name, 10).fromNewest();

        try (var reader = source.open(source.splits(task(a)).get(0), null, task(a))) {
            assertEquals(List.of(), drain(reader));
            topic.publish("new");
            assertEquals(List.of("new"), drain(reader));
        }
    }

    @Test
    void aReaderTooFarBehindSkipsToTheOldestMessageRetained() throws Exception {
        String name = "overrun-" + run;
        ReliableTopic<Integer> topic = a.memberTopic(name, 5);
        TopicStreamSource<Integer> source = TopicStreamSource.of(name, 5);
        TopicStreamSource.Log split = source.splits(task(a)).get(0);
        byte[] start;
        try (var reader = source.open(split, null, task(a))) {
            start = reader.position();
        }
        IntStream.range(0, 12).forEach(topic::publish);

        try (var reader = source.open(split, start, task(a))) {
            assertEquals(List.of(7, 8, 9, 10, 11), drain(reader));
            assertEquals(12, position(reader.position()));
        }
    }

    @Test
    void aPositionBeyondARecreatedTopicReadsItFromItsOldestMessage() throws Exception {
        String name = "recreated-" + run;
        ReliableTopic<Integer> topic = a.memberTopic(name, 100);
        IntStream.range(0, 3).forEach(topic::publish);
        TopicStreamSource<Integer> source = TopicStreamSource.of(name, 100);
        TopicStreamSource.Log split = source.splits(task(a)).get(0);
        // Kept by a checkpoint of the topic as it was before it was destroyed and created again.
        byte[] beyond = ByteBuffer.allocate(Long.BYTES).putLong(1_000).array();

        try (var reader = source.open(split, beyond, task(a))) {
            assertEquals(List.of(0, 1, 2), drain(reader));
            assertEquals(3, position(reader.position()));
        }
    }

    @Test
    void anIdleTopicReaderWaitsAboutMaxWait() throws Exception {
        String name = "idle-" + run;
        a.memberTopic(name, 10);
        TopicStreamSource<String> source = TopicStreamSource.of(name, 10);
        try (var reader = source.open(source.splits(task(a)).get(0), null, task(a))) {
            long start = System.nanoTime();
            List<String> out = new ArrayList<>();
            assertTrue(reader.poll(Duration.ofMillis(200), emitter(out)));
            long took = Duration.ofNanos(System.nanoTime() - start).toMillis();
            assertTrue(took >= 150 && took < 2000, took + " ms");
            assertEquals(List.of(), out);
        }
    }

    // --- topic sink ---

    @Test
    void theTopicSinkPublishesByBatchesAndAtEachCheckpoint() throws Exception {
        String name = "alerts-" + run;
        StreamSink<String> sink = TopicStreamSink.of(name, 1000);
        var subscription = b.<String>memberTopic(name, 1000).subscribe("reader");
        try (var writer = sink.open(0, 1, task(a))) {
            writer.write("a");
            writer.write("b");
            assertEquals(null, subscription.poll(), "held until the batch is full or a checkpoint");
            byte[] prepared = writer.prepare(1);
            assertEquals(0, prepared.length);
            assertEquals("a", subscription.poll(), "published at the checkpoint, before it completes");
            writer.commit(1, prepared);
            for (int i = 0; i < TopicStreamSink.BATCH; i++) {
                writer.write("full " + i);
            }
        }
        assertEquals("b", subscription.poll());
        assertEquals("full 0", subscription.poll(), "a full batch goes without waiting for a checkpoint");
    }

    // --- file source ---

    @Test
    void theFileSourceReadsTheLinesOfEachVisibleFileOldestFirst() throws Exception {
        write(dir.resolve("b.txt"), "b1\nb2\n", 2_000);
        write(dir.resolve("a.txt"), "a1\r\na2", 1_000); // no final line end
        write(dir.resolve(".hidden"), "no\n", 500);
        write(dir.resolve("_temporary"), "no\n", 500);
        Files.createDirectory(dir.resolve("sub"));
        FileStreamSource source = FileStreamSource.of(dir.toString());

        try (var reader = source.open(source.splits(task(a)).get(0), null, task(a))) {
            assertEquals(List.of("a1", "a2", "b1", "b2"), drain(reader));
        }
    }

    @Test
    void aFileReaderReopenedAtItsPositionGoesOnMidFileAndWithNewFiles() throws Exception {
        String lines =
                IntStream.range(0, 3000).mapToObj(i -> "line " + i + "\n").reduce("", String::concat);
        write(dir.resolve("big.txt"), lines, 1_000);
        write(dir.resolve("small.txt"), "s0\ns1\n", 2_000);
        FileStreamSource source = FileStreamSource.of(dir.toString()).scanInterval(Duration.ofMillis(10));
        FileStreamSource.Share split = source.splits(task(a)).get(0);

        List<String> read = new ArrayList<>();
        byte[] kept;
        try (var reader = source.open(split, null, task(a))) {
            assertTrue(reader.poll(WAIT, emitter(read)));
            assertEquals(FileStreamSource.BATCH, read.size(), "one batch, mid-file");
            kept = reader.position();
            drain(reader); // read on, lost with the member
        }
        try (var reader = source.open(split, kept, task(b))) {
            read.addAll(drain(reader));
            byte[] after = reader.position();
            write(dir.resolve("late.txt"), "l0\n", 3_000);
            List<String> late = drain(reader);
            assertEquals(List.of("l0"), late);
            read.addAll(late);
            try (var again = source.open(split, after, task(a))) {
                assertEquals(List.of("l0"), drain(again), "finished files are not read again");
            }
        }
        List<String> expected = new ArrayList<>();
        IntStream.range(0, 3000).forEach(i -> expected.add("line " + i));
        expected.addAll(List.of("s0", "s1", "l0"));
        assertEquals(expected, read);
    }

    @Test
    void theFilesAreSpreadOverTheSplitsEachReadOnce() throws Exception {
        for (int i = 0; i < 20; i++) {
            write(dir.resolve("f" + i + ".txt"), "f" + i + "\n", 1_000 + i);
        }
        FileStreamSource source = FileStreamSource.of(dir.toString()).splits(3);
        List<FileStreamSource.Share> splits = source.splits(task(a));
        assertEquals(List.of("files-0-of-3", "files-1-of-3", "files-2-of-3"), ids(splits));

        List<String> read = new ArrayList<>();
        Set<Integer> busy = new HashSet<>();
        for (var split : splits) {
            try (var reader = source.open(split, null, task(a))) {
                List<String> mine = drain(reader);
                if (!mine.isEmpty()) {
                    busy.add(split.index());
                }
                read.addAll(mine);
            }
        }
        assertEquals(20, read.size());
        assertEquals(20, new HashSet<>(read).size());
        assertEquals(3, busy.size(), "every split has files");
    }

    @Test
    void onceReadsTheFilesThereThenEnds() throws Exception {
        write(dir.resolve("x.txt"), "x\n", 1_000);
        FileStreamSource source = FileStreamSource.of(dir.toString()).once();
        try (var reader = source.open(source.splits(task(a)).get(0), null, task(a))) {
            List<String> out = new ArrayList<>();
            while (reader.poll(WAIT, emitter(out))) {
                assertTrue(out.size() <= 1);
            }
            assertEquals(List.of("x"), out);
        }
    }

    @Test
    void aMissingDirectoryDoesNotForgetCompletedFilesEvenAcrossARestart() throws Exception {
        Path input = Files.createDirectory(dir.resolve("in"));
        write(input.resolve("old.txt"), "old\n", 1_000);
        var source = FileStreamSource.of(input.toString()).scanInterval(Duration.ofMillis(1));
        var split = source.splits(task(a)).getFirst();
        try (var reader = source.open(split, null, task(a))) {
            assertEquals(List.of("old"), drain(reader));
            Path away = Files.move(input, dir.resolve("away"));
            assertEquals(List.of(), drain(reader));
            byte[] during = reader.position();
            try (var restarted = source.open(split, during, task(b))) {
                assertEquals(List.of(), drain(restarted));
                Files.move(away, input);
                write(input.resolve("new.txt"), "new\n", 2_000);
                assertEquals(List.of("new"), drain(reader));
                assertEquals(List.of("new"), drain(restarted));
            }
        }
    }

    @Test
    void aMidFilePositionSurvivesRestoringWhileTheDirectoryIsAbsent() throws Exception {
        Path input = Files.createDirectory(dir.resolve("in"));
        write(input.resolve("lines.txt"), "first\n".repeat(FileStreamSource.BATCH) + "last\n", 1_000);
        var source = FileStreamSource.of(input.toString()).scanInterval(Duration.ofMillis(1));
        var split = source.splits(task(a)).getFirst();
        byte[] before;
        try (var reader = source.open(split, null, task(a))) {
            List<String> read = new ArrayList<>();
            assertTrue(reader.poll(WAIT, emitter(read)));
            assertEquals(FileStreamSource.BATCH, read.size());
            before = reader.position();
        }
        Path away = Files.move(input, dir.resolve("away"));
        byte[] during;
        try (var reader = source.open(split, before, task(b))) {
            assertEquals(List.of(), drain(reader));
            during = reader.position();
            assertArrayEquals(before, during);
            Files.move(away, input);
            assertEquals(List.of("last"), drain(reader));
        }
        try (var restarted = source.open(split, during, task(a))) {
            assertEquals(List.of("last"), drain(restarted));
        }
    }

    @Test
    void aFileMissingFromASuccessfulScanCanBeReadAgainAfterRecreation() throws Exception {
        Path file = dir.resolve("orders.txt");
        write(file, "old\n", 1_000);
        var source = FileStreamSource.of(dir.toString()).scanInterval(Duration.ofMillis(1));
        var split = source.splits(task(a)).getFirst();
        try (var reader = source.open(split, null, task(a))) {
            assertEquals(List.of("old"), drain(reader));
            Files.delete(file);
            assertEquals(List.of(), drain(reader));
            write(file, "new\n", 2_000);
            assertEquals(List.of("new"), drain(reader));
        }
    }

    @Test
    void aFileGoneWhileBeingReadIsSkipped() throws Exception {
        String lines = IntStream.range(0, 2000).mapToObj(i -> i + "\n").reduce("", String::concat);
        write(dir.resolve("gone.txt"), lines, 1_000);
        write(dir.resolve("next.txt"), "n\n", 2_000);
        FileStreamSource source = FileStreamSource.of(dir.toString());
        FileStreamSource.Share split = source.splits(task(a)).get(0);
        byte[] kept;
        try (var reader = source.open(split, null, task(a))) {
            reader.poll(WAIT, emitter(new ArrayList<>()));
            kept = reader.position();
        }
        Files.delete(dir.resolve("gone.txt"));
        try (var reader = source.open(split, kept, task(a))) {
            assertEquals(List.of("n"), drain(reader));
        }
    }

    @Test
    void aSymbolicLinkInTheDirectoryIsNotRead() throws Exception {
        Path outside = Files.createDirectory(dir.resolve("_outside"));
        write(outside.resolve("secret.txt"), "secret\n", 500);
        Files.createSymbolicLink(dir.resolve("link.txt"), outside.resolve("secret.txt"));
        write(dir.resolve("plain.txt"), "plain\n", 1_000);
        FileStreamSource source = FileStreamSource.of(dir.toString());
        try (var reader = source.open(source.splits(task(a)).get(0), null, task(a))) {
            assertEquals(List.of("plain"), drain(reader));
        }
    }

    @Test
    void aCheckpointNamingAFileOutsideTheDirectoryIsRefused() throws Exception {
        Path inside = Files.createDirectory(dir.resolve("in"));
        write(dir.resolve("secret.txt"), "secret\n", 500);
        FileStreamSource source = FileStreamSource.of(inside.toString());
        FileStreamSource.Share split = source.splits(task(a)).get(0);
        for (String name : List.of("../secret.txt", "..", "a/b", "a\\b", "")) {
            byte[] forged = position(name.isEmpty() ? "x" : name, 0, name.isEmpty() ? List.of("") : List.of());
            IOException e = assertThrows(IOException.class, () -> source.open(split, forged, task(a)), name);
            assertTrue(e.getMessage().contains("outside its directory"), e.getMessage());
        }
        // A sink's prepared checkpoint is checked the same way.
        StreamSink<String> sink = FileStreamSink.of(dir.resolve("out").toString());
        try (var writer = sink.open(0, 1, task(a))) {
            byte[] prepared = names("../../escaped.txt");
            assertThrows(IOException.class, () -> writer.commit(1, prepared));
            assertThrows(IOException.class, () -> writer.abort(1, prepared));
        }
    }

    @Test
    void aLineLongerThanTheLimitFailsTheRead() throws Exception {
        write(dir.resolve("long.txt"), "short\n" + "x".repeat(200) + "\nnever\n", 1_000);
        FileStreamSource source = FileStreamSource.of(dir.toString()).maxLineBytes(100);
        try (var reader = source.open(source.splits(task(a)).get(0), null, task(a))) {
            List<String> read = new ArrayList<>();
            IOException e = assertThrows(IOException.class, () -> reader.poll(WAIT, emitter(read)));
            assertTrue(e.getMessage().contains("longer than 100 bytes"), e.getMessage());
        }
        // Exactly the limit, with a \r\n end, reads.
        write(dir.resolve("long.txt"), "y".repeat(100) + "\r\n", 1_000);
        try (var reader = source.open(source.splits(task(a)).get(0), null, task(a))) {
            assertEquals(List.of("y".repeat(100)), drain(reader));
        }
    }

    private static byte[] position(String file, long offset, List<String> finished) throws IOException {
        ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        try (var out = new DataOutputStream(bytes)) {
            out.writeUTF(file);
            out.writeLong(offset);
            out.writeInt(finished.size());
            for (String name : finished) {
                out.writeUTF(name);
            }
        }
        return bytes.toByteArray();
    }

    private static byte[] names(String... names) throws IOException {
        ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        try (var out = new DataOutputStream(bytes)) {
            out.writeInt(names.length);
            for (String name : names) {
                out.writeUTF(name);
            }
        }
        return bytes.toByteArray();
    }

    // --- file sink ---

    @Test
    void theFileSinkShowsAFileOnlyOnceItsCheckpointIsCommitted() throws Exception {
        Path out = dir.resolve("out");
        StreamSink<Integer> sink = FileStreamSink.of(out.toString());
        try (var writer = sink.open(2, 4, task(a))) {
            for (int i = 0; i < 3; i++) {
                writer.write(i);
            }
            assertEquals(List.of(), visible(out));
            byte[] prepared = writer.prepare(7);
            assertEquals(List.of(), visible(out), "prepared, not visible");
            writer.write(3); // the next checkpoint's
            writer.commit(7, prepared);
            List<Path> files = visible(out);
            assertEquals(1, files.size());
            assertTrue(files.get(0).getFileName().toString().matches("part-00002-000000000007-000-\\w{8}\\.txt"));
            assertEquals(List.of("0", "1", "2"), Files.readAllLines(files.get(0)));

            writer.commit(7, prepared); // repeated after a restart: nothing more
            assertEquals(files, visible(out));
            assertTrue(writer.prepare(8).length > 0, "the element of checkpoint 8 is prepared");
        }
    }

    @Test
    void aRestartCompletesAPartiallyPublishedCheckpointWithoutDuplicatingTheFirstFile() throws Exception {
        Path out = dir.resolve("out");
        var sink = FileStreamSink.<String>of(out.toString()).rollBytes(1);
        byte[] prepared;
        Path first;
        try (var writer = sink.open(0, 1, task(a))) {
            writer.write("first");
            writer.write("second");
            prepared = writer.prepare(7);
            assertEquals(List.of(), visible(out));
            assertEquals(2, hidden(out).size());
            // Make the second rename fail after the first one has succeeded.
            Path second = out.resolve(hidden(out).get(1));
            Path unavailable = Files.move(second, dir.resolve("unavailable"));
            assertThrows(java.nio.file.NoSuchFileException.class, () -> writer.commit(7, prepared));
            assertEquals(1, visible(out).size());
            first = visible(out).getFirst();
            assertEquals(List.of("first"), Files.readAllLines(first));
            Files.move(unavailable, second);
        }
        try (var restarted = sink.open(0, 1, task(b))) {
            restarted.commit(7, prepared);
            restarted.recover(7);
        }
        // The last commit succeeded but its acknowledgment was lost.
        try (var again = sink.open(0, 1, task(a))) {
            again.commit(7, prepared);
            again.recover(7);
        }
        List<Path> files = visible(out);
        assertEquals(2, files.size());
        assertEquals(first, files.getFirst());
        assertEquals(List.of("first"), Files.readAllLines(first));
        assertEquals(List.of("second"), Files.readAllLines(files.getLast()));
        assertEquals(List.of(), hidden(out));
    }

    @Test
    void aFileTakenByAReaderAfterItsCommitIsNotCommittedAgainAfterARestart() throws Exception {
        Path out = dir.resolve("out");
        StreamSink<String> sink = FileStreamSink.of(out.toString());
        byte[] prepared;
        try (var writer = sink.open(0, 1, task(a))) {
            writer.write("a");
            prepared = writer.prepare(7);
            writer.commit(7, prepared);
        }
        for (Path published : visible(out)) {
            Files.delete(published); // a drop box: the reader takes each file away
        }
        try (var restarted = sink.open(0, 1, task(b))) {
            restarted.commit(7, prepared); // what a restart from checkpoint 7 does first
            restarted.recover(7);
        }
        assertEquals(List.of(), visible(out));
    }

    @Test
    void aNewWriterCommitsWhatADeadOnePrepared() throws Exception {
        Path out = dir.resolve("out");
        StreamSink<String> sink = FileStreamSink.of(out.toString());
        var dead = sink.open(0, 1, task(a));
        dead.write("kept");
        byte[] prepared = dead.prepare(3);
        dead.write("never prepared");
        dead.close(); // the member dies: its in-progress file stays behind
        assertTrue(hidden(out).stream().anyMatch(n -> n.endsWith(".inprogress")));

        try (var writer = sink.open(0, 1, task(b))) {
            assertFalse(hidden(out).stream().anyMatch(n -> n.endsWith(".inprogress")), "left-overs deleted");
            writer.commit(3, prepared);
            writer.commit(3, prepared);
        }
        List<Path> files = visible(out);
        assertEquals(1, files.size());
        assertEquals(List.of("kept"), Files.readAllLines(files.get(0)));
        assertEquals(List.of(), hidden(out));
    }

    @Test
    void aRestartedWriterDeletesWhatADeadOnePreparedForACheckpointNotKept() throws Exception {
        Path out = dir.resolve("out");
        StreamSink<String> sink = FileStreamSink.of(out.toString());
        var dead = sink.open(0, 2, task(a));
        dead.write("kept");
        byte[] kept = dead.prepare(3);
        dead.write("lost with checkpoint 4");
        dead.prepare(4); // the member dies before checkpoint 4 completes
        dead.close();
        try (var other = sink.open(1, 2, task(a))) {
            other.write("another subtask's");
            other.prepare(4);
        }
        assertEquals(3, hidden(out).stream().filter(n -> n.endsWith(".pending")).count());

        try (var writer = sink.open(0, 2, task(b))) {
            writer.commit(3, kept); // the restored checkpoint 3
            writer.recover(3);
        }
        List<Path> files = visible(out);
        assertEquals(1, files.size());
        assertEquals(List.of("kept"), Files.readAllLines(files.get(0)));
        List<String> left = hidden(out);
        assertEquals(1, left.size(), left.toString());
        assertTrue(left.get(0).startsWith(".4-part-00001-"), "another subtask's pending file is kept: " + left);
    }

    @Test
    void cleanupKeepsBothKindsOfHiddenFilesOfAnOverlappingPrefix() throws Exception {
        Path out = dir.resolve("out");
        FileStreamSink<String> sink = FileStreamSink.of(out.toString());
        try (var east = sink.named("sales-00000-east", ".txt").open(0, 1, task(a))) {
            east.write("first");
            byte[] prepared = east.prepare(1);
            east.write("second");
            List<String> files = hidden(out);
            assertEquals(2, files.size());
            try (var sales = sink.named("sales", ".txt").open(0, 1, task(b))) {
                assertEquals(files, hidden(out));
                sales.recover(0);
                assertEquals(files, hidden(out));
            }
            east.commit(1, prepared);
            east.commit(2, east.prepare(2));
        }
        List<Path> published = visible(out);
        assertEquals(2, published.size());
        assertEquals(List.of("first"), Files.readAllLines(published.get(0)));
        assertEquals(List.of("second"), Files.readAllLines(published.get(1)));
    }

    @Test
    void aMissingPreparedFileNeedsAPublishedFileToCountAsCommitted() throws Exception {
        Path out = dir.resolve("out");
        try (var writer = FileStreamSink.<String>of(out.toString()).open(0, 1, task(a))) {
            writer.write("first");
            byte[] prepared = writer.prepare(1);
            Files.delete(out.resolve(hidden(out).getFirst()));
            assertThrows(java.nio.file.NoSuchFileException.class, () -> writer.commit(1, prepared));
            assertEquals(List.of(), visible(out));
        }
    }

    @Test
    void anAbortedCheckpointLeavesNothing() throws Exception {
        Path out = dir.resolve("out");
        StreamSink<String> sink = FileStreamSink.of(out.toString());
        try (var writer = sink.open(0, 1, task(a))) {
            writer.write("x");
            byte[] prepared = writer.prepare(1);
            writer.abort(1, prepared);
            writer.abort(1, prepared);
            assertArrayEquals(new byte[0], writer.prepare(2), "nothing written since");
        }
        assertEquals(List.of(), visible(out));
        assertEquals(List.of(), hidden(out));
    }

    @Test
    void aLargeCheckpointRollsOverSeveralFiles() throws Exception {
        Path out = dir.resolve("out");
        StreamSink<String> sink = FileStreamSink.<String>of(out.toString()).rollBytes(100);
        try (var writer = sink.open(0, 1, task(a))) {
            for (int i = 0; i < 50; i++) {
                writer.write("element " + i); // 10 or 11 bytes
            }
            writer.commit(1, writer.prepare(1));
        }
        List<Path> files = visible(out);
        assertTrue(files.size() >= 5, files.toString());
        List<String> all = new ArrayList<>();
        for (Path f : files) {
            all.addAll(Files.readAllLines(f));
        }
        assertEquals(IntStream.range(0, 50).mapToObj(i -> "element " + i).toList(), all);
    }

    @Test
    void theFileSinkAndSourceWorkOnLegioFiles() throws Exception {
        LegioFiles files = LegioFiles.on(a, "stream-" + run);
        files.createDirectories("data");
        String location = files.path("data").toUri().toString();
        StreamSink<String> sink = FileStreamSink.of(location);
        try (var writer = sink.open(0, 1, task(a))) {
            writer.write("one");
            writer.write("two");
            byte[] prepared = writer.prepare(1);
            writer.commit(1, prepared);
            writer.commit(1, prepared);
        }
        assertEquals(
                1, files.list("data").stream().filter(FileStreamSource::visible).count());

        FileStreamSource source = FileStreamSource.of(location).once();
        try (var reader = source.open(source.splits(task(b)).get(0), null, task(b))) {
            assertEquals(List.of("one", "two"), drain(reader));
        }
    }

    // --- helpers ---

    private static LegioNode start(String cluster, int port, int... seeds) {
        LegioConfig.Builder builder = LegioConfig.builder()
                .service(io.fginc.legio.files.api.LegioFiles.SERVICE)
                .clusterName(cluster)
                .bindAddress("127.0.0.1")
                .persistIdentity(false)
                .publicAddress("127.0.0.1")
                .port(port)
                .portAutoIncrement(false)
                .multicast(false)
                .banner(false)
                .probeInterval(Duration.ofMillis(100))
                .probeTimeout(Duration.ofMillis(50))
                .suspicionTimeout(Duration.ofMillis(1000))
                .syncInterval(Duration.ofMillis(300))
                .callTimeout(Duration.ofMillis(1500))
                .operationTimeout(Duration.ofSeconds(10));
        for (int seed : seeds) {
            builder.seeds("127.0.0.1:" + seed);
        }
        LegioNode legio = LegioNode.start(builder.build());
        STARTED.add(legio);
        return legio;
    }

    static TaskContext task(LegioNode legio) {
        return new TaskContext() {
            @Override
            public LegioNode legio() {
                return legio;
            }

            @Override
            public Member member() {
                return legio.localMember();
            }

            @Override
            public <K, V> LegioMap<K, V> map(String name) {
                return legio.memberMap(name);
            }
        };
    }

    /** Polls until a poll emits nothing, or the split ends. */
    static <T> List<T> drain(StreamSource.Reader<T> reader) throws Exception {
        List<T> out = new ArrayList<>();
        while (true) {
            int before = out.size();
            boolean more = reader.poll(WAIT, emitter(out));
            if (!more || out.size() == before) {
                return out;
            }
        }
    }

    static <T> StreamSource.Emitter<T> emitter(List<T> out) {
        return new StreamSource.Emitter<>() {
            @Override
            public void emit(T element) {
                out.add(element);
            }

            @Override
            public void emit(T element, long eventTime) {
                out.add(element);
            }
        };
    }

    private static long position(byte[] position) {
        return java.nio.ByteBuffer.wrap(position).getLong();
    }

    private static List<String> ids(List<? extends StreamSource.Split> splits) {
        return splits.stream().map(StreamSource.Split::id).toList();
    }

    private static void write(Path file, String content, long modified) throws IOException {
        Files.writeString(file, content, StandardCharsets.UTF_8);
        Files.setLastModifiedTime(file, FileTime.fromMillis(modified));
    }

    private static List<Path> visible(Path directory) throws IOException {
        if (!Files.isDirectory(directory)) {
            return List.of();
        }
        try (Stream<Path> listed = Files.list(directory)) {
            return listed.filter(p -> FileStreamSource.visible(p.getFileName().toString()))
                    .sorted()
                    .toList();
        }
    }

    /** The hidden files of {@code directory}, but the note of each subtask's last commit. */
    private static List<String> hidden(Path directory) throws IOException {
        try (Stream<Path> listed = Files.list(directory)) {
            return listed.map(p -> p.getFileName().toString())
                    .filter(n -> !FileStreamSource.visible(n) && !n.contains("-committed-"))
                    .sorted()
                    .toList();
        }
    }
}

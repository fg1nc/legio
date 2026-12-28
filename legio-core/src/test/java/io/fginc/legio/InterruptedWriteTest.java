package io.fginc.legio;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.fginc.legio.LegioConfig.PersistenceSync;
import io.fginc.legio.internal.store.FileDisk;
import io.fginc.legio.spi.StorageDisk;
import java.nio.ByteBuffer;
import java.nio.channels.ClosedChannelException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.locks.LockSupport;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

/** An interrupted caller must not cost the member its journals: only a failing disk does. */
class InterruptedWriteTest {
    @TempDir
    Path tmp;

    @AfterEach
    void clearTheInterruption() {
        Thread.interrupted();
    }

    @ParameterizedTest
    @EnumSource(PersistenceSync.class)
    void aMemberKeepsWritingAfterAnInterruptedCall(PersistenceSync sync) throws Exception {
        var config = LegioConfig.builder()
                .clusterName("interrupted-" + sync)
                .port(TestPorts.free(1)[0])
                .bindAddress("127.0.0.1")
                .multicast(false)
                .banner(false)
                .partitionCount(3)
                .dataDir(tmp)
                .persistentMaps("*")
                .persistenceSync(sync)
                .build();
        try (var node = LegioNode.start(config)) {
            var map = node.<Integer, String>memberMap("map");
            for (int key = 0; key < 20; key++) map.put(key, "before");
            for (int key = 0; key < 20; key++) {
                Thread.currentThread().interrupt();
                try {
                    map.put(key, "interrupted");
                } catch (RuntimeException allowed) {
                    // The caller may learn about its interruption, the member must not suffer from it.
                }
                Thread.interrupted();
            }
            for (int key = 0; key < 20; key++) map.put(key, "after");
        }
        try (var node = LegioNode.start(config)) {
            var map = node.<Integer, String>memberMap("map");
            for (int key = 0; key < 20; key++) assertEquals("after", map.get(key));
        }
    }

    @Test
    void anInterruptedThreadWritesAndSyncsAndStaysInterrupted() throws Exception {
        Path path = tmp.resolve("journal");
        try (StorageDisk.AppendFile file = FileDisk.INSTANCE.create(path)) {
            Thread.currentThread().interrupt();
            file.append(ByteBuffer.wrap(new byte[] {1, 2}), ByteBuffer.wrap(new byte[] {3}));
            file.force();
            assertTrue(Thread.interrupted());
            file.append(ByteBuffer.wrap(new byte[] {4}));
            file.force();
            assertEquals(4, file.size());
        }
        assertEquals(4, Files.size(path));
    }

    @Test
    void aClosedFileRefusesToSync() throws Exception {
        var file = FileDisk.INSTANCE.create(tmp.resolve("journal"));
        file.close();
        assertThrows(ClosedChannelException.class, file::force);
    }

    /** Interruptions that land inside the writes and the syncs, not only before them. */
    @Test
    void interruptionsAtAnyMomentLoseAndRepeatNothing() throws Exception {
        Path path = tmp.resolve("journal");
        int records = 20_000;
        Thread writer = Thread.currentThread();
        var writing = new AtomicBoolean(true);
        Thread interrupter = Thread.ofPlatform().start(() -> {
            while (writing.get()) {
                writer.interrupt();
                LockSupport.parkNanos(20_000);
            }
        });
        try (StorageDisk.AppendFile file = FileDisk.INSTANCE.create(path);
                var others = Executors.newVirtualThreadPerTaskExecutor()) {
            // One thread may sync the file while another appends to it.
            var syncing = others.submit(() -> {
                for (int i = 0; i < 200; i++) file.force();
                return null;
            });
            for (int i = 0; i < records; i++) {
                file.append(
                        ByteBuffer.allocate(4).putInt(i).flip(),
                        ByteBuffer.allocate(4).putInt(~i).flip());
                if (i % 100 == 0) file.force();
            }
            file.force();
            while (!syncing.isDone()) Thread.onSpinWait();
            assertEquals(Future.State.SUCCESS, syncing.state());
        } finally {
            writing.set(false);
            // The interruptions sent to this thread must not cut the wait short.
            while (interrupter.isAlive()) Thread.onSpinWait();
            Thread.interrupted();
        }
        ByteBuffer content = ByteBuffer.wrap(Files.readAllBytes(path));
        assertEquals(records * 8, content.remaining());
        for (int i = 0; i < records; i++) {
            assertEquals(i, content.getInt());
            assertEquals(~i, content.getInt());
        }
    }
}

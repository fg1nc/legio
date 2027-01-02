package io.fginc.legio.raft;

import com.sun.management.ThreadMXBean;
import io.fginc.legio.internal.store.FileDisk;
import java.io.IOException;
import java.lang.management.ManagementFactory;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.List;
import java.util.Locale;
import java.util.Random;

/**
 * Time the durable replacement of an already encoded snapshot with no log suffix.
 * Includes both file syncs and renames. Counts heap allocations on the writer thread only,
 * excluding native buffers, sync helper threads, encoding and replication.
 *
 * <p>Run the same probe with JDK 25 on each revision:
 * <pre>
 * ./gradlew --max-workers=3 :legio-raft:classes
 * CP=legio-core/build/classes/java/main:legio-api/build/classes/java/main:legio-raft/build/classes/java/main
 * javac -proc:none -cp "$CP" -d build/snapshot-probe scripts/performance/RaftDiskSnapshotProbe.java
 * java -Xms1g -Xmx1g -cp "${CP}:build/snapshot-probe" io.fginc.legio.raft.RaftDiskSnapshotProbe
 * </pre>
 */
public final class RaftDiskSnapshotProbe {
    private static final int WARMUP = 3;
    private static final int SAMPLES = 9;

    public static void main(String[] args) throws IOException {
        var bean = ManagementFactory.getPlatformMXBean(ThreadMXBean.class);
        if (bean == null || !bean.isThreadAllocatedMemorySupported()) {
            throw new IllegalStateException("Writer allocations unavailable");
        }
        bean.setThreadAllocatedMemoryEnabled(true);
        Path dir = Files.createTempDirectory("raft-snapshot-");
        try (var storage = new DiskRaftStorage(FileDisk.INSTANCE, dir)) {
            storage.load();
            for (int mib : new int[] {1, 16, 100}) {
                measure(storage, bean, mib * 1024 * 1024);
            }
        } finally {
            for (String file : List.of("snapshot.tmp", "snapshot", "log.tmp", "log")) {
                Files.deleteIfExists(dir.resolve(file));
            }
            Files.delete(dir);
        }
    }

    private static void measure(DiskRaftStorage storage, ThreadMXBean bean, int size) throws IOException {
        byte[] data = new byte[size];
        new Random(123).nextBytes(data);
        var snapshot = new RaftStorage.Snapshot(1, 1, 1, List.of(), data);
        long[] times = new long[SAMPLES];
        long[] allocated = new long[SAMPLES];
        for (int i = -WARMUP; i < SAMPLES; i++) {
            long before = bean.getCurrentThreadAllocatedBytes();
            long start = System.nanoTime();
            storage.saveSnapshot(snapshot, List.of());
            long elapsed = System.nanoTime() - start;
            if (i >= 0) {
                times[i] = elapsed;
                allocated[i] = bean.getCurrentThreadAllocatedBytes() - before;
            }
        }
        Arrays.sort(times);
        Arrays.sort(allocated);
        System.out.printf(
                Locale.ROOT,
                "bytes=%d warmup=%d samples=%d medianWriterHeapBytes=%d medianSaveMs=%.3f%n",
                size,
                WARMUP,
                SAMPLES,
                allocated[SAMPLES / 2],
                times[SAMPLES / 2] / 1e6);
    }
}

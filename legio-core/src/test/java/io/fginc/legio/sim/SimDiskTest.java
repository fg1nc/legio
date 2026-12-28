package io.fginc.legio.sim;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.file.Path;
import java.util.List;
import java.util.Random;
import org.junit.jupiter.api.Test;

class SimDiskTest {
    @Test
    void directoryAndFileOperationsAgreeOnRelativeAndAbsoluteNames() throws Exception {
        SimDisk disk = new SimDisk();
        Path dir = Path.of("data", "maps", "0");
        Path journal = dir.resolve("journal");
        disk.createDirectories(dir);
        for (Path parent = dir.toAbsolutePath().getParent(); parent != null; parent = parent.getParent()) {
            disk.syncDirectory(parent);
        }
        try (var file = disk.create(journal)) {
            file.append(ByteBuffer.wrap(new byte[] {42}));
            file.force();
        }
        disk.syncDirectory(dir.toAbsolutePath());
        disk.powerLoss(new Random(5));
        assertEquals(List.of(journal), disk.list(dir));
        assertEquals(List.of(journal.toAbsolutePath()), disk.list(dir.toAbsolutePath()));
        assertEquals(42, disk.read(journal.toAbsolutePath()).read());
        var lock = disk.lock(journal);
        try (lock) {
            assertThrows(IOException.class, () -> disk.lock(journal.toAbsolutePath()));
        }
        Path target = dir.resolve("snapshot");
        disk.move(journal.toAbsolutePath(), target);
        assertTrue(disk.exists(target.toAbsolutePath()));
        disk.delete(target.toAbsolutePath());
        assertTrue(disk.list(dir).isEmpty());
    }
}

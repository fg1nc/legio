package io.fginc.legio;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.fginc.legio.api.LegioException;
import java.nio.file.Path;
import java.util.Map;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class FileStorageConfigTest {

    @TempDir
    Path tmp;

    @Test
    void blocksStayInMemoryByDefault() {
        LegioConfig config = LegioConfig.builder().environment(Map.of()).build();
        assertEquals(LegioConfig.FileStorage.MEMORY, config.fileStorage());
        assertEquals(Runtime.getRuntime().maxMemory() / 2, config.fileStorageMaxBytes());
        assertTrue(config.fileStorageSync());
        assertEquals(8L << 20, config.fileStorageScrubRate());
    }

    @Test
    void theDefaultLimitFollowsTheStorageWhateverTheOrderOfTheSettings() {
        assertEquals(
                Long.MAX_VALUE,
                LegioConfig.builder()
                        .fileStorage(LegioConfig.FileStorage.DISK)
                        .build()
                        .fileStorageMaxBytes());
        assertEquals(
                42,
                LegioConfig.builder()
                        .fileStorageMaxBytes(42)
                        .fileStorage(LegioConfig.FileStorage.MEMORY)
                        .build()
                        .fileStorageMaxBytes());
    }

    @Test
    void theEnvironmentPutsThemOnDisk() {
        LegioConfig config = LegioConfig.builder()
                .environment(Map.of(
                        "LEGIO_FILES_STORE", "DISK",
                        "LEGIO_FILES_DIR", "/data/blocks",
                        "LEGIO_FILES_MAX_BYTES", "500g",
                        "LEGIO_FILES_SYNC", "false",
                        "LEGIO_FILES_SCRUB_RATE", "0"))
                .build();
        assertEquals(LegioConfig.FileStorage.DISK, config.fileStorage());
        assertEquals(Path.of("/data/blocks"), config.fileStorageDir());
        assertEquals(500L << 30, config.fileStorageMaxBytes());
        assertFalse(config.fileStorageSync());
        assertEquals(0, config.fileStorageScrubRate());
        assertEquals(
                1536L,
                LegioConfig.builder()
                        .environment(Map.of("LEGIO_FILES_MAX_BYTES", "1536"))
                        .build()
                        .fileStorageMaxBytes());
        assertThrows(
                IllegalArgumentException.class,
                () -> LegioConfig.builder().environment(Map.of("LEGIO_FILES_STORE", "tape")));
        assertThrows(
                IllegalArgumentException.class,
                () -> LegioConfig.builder().environment(Map.of("LEGIO_FILES_MAX_BYTES", "-1k")));
        assertThrows(
                IllegalArgumentException.class,
                () -> LegioConfig.builder().environment(Map.of("LEGIO_FILES_MAX_BYTES", "9999999t")));
    }

    @Test
    void blocksOnDiskNeedADirectory() {
        LegioException e = assertThrows(
                LegioException.class,
                () -> LegioNode.start(LegioConfig.builder()
                        .persistIdentity(false)
                        .multicast(false)
                        .banner(false)
                        .bindAddress("127.0.0.1")
                        .fileStorage(LegioConfig.FileStorage.DISK)
                        .build()));
        assertTrue(e.getMessage().contains("LEGIO_FILES_DIR"), e.getMessage());
    }

    @Test
    void twoNodesCannotShareABlockDirectory() {
        LegioConfig.Builder config = LegioConfig.builder()
                .persistIdentity(false)
                .multicast(false)
                .banner(false)
                .bindAddress("127.0.0.1")
                .publicAddress("127.0.0.1")
                .fileStorage(LegioConfig.FileStorage.DISK)
                .fileStorageDir(tmp);
        LegioNode first = LegioNode.start(config.build());
        try {
            LegioException e = assertThrows(LegioException.class, () -> LegioNode.start(config.build()));
            assertTrue(e.getMessage().contains("in use"), e.getMessage());
        } finally {
            first.node().crash();
        }
    }
}

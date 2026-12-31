package io.fginc.legio.server;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;

import io.fginc.legio.LegioConfig;
import io.fginc.legio.api.LegioException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class ServerHeapTest {
    private static final long GIB = 1L << 30;

    @Test
    void acceptsOnlyASizeThatFitsBesideTheOffHeapMaps() {
        assertEquals("8g", ServerHeap.check(" 8G ", Long.MAX_VALUE, 16 * GIB));
        assertEquals("128m", ServerHeap.check("128m", 2 * GIB, 16 * GIB));
        assertEquals("13g", ServerHeap.check("13g", 2 * GIB, 16 * GIB));
        for (String size : List.of("", "8", "8t", "0g", "-1g", "1.5g", "127m", "14g", "16g", "8g -XX:+UseZGC"))
            assertThrows(LegioException.class, () -> ServerHeap.check(size, 2 * GIB, 16 * GIB), size);
    }

    @Test
    void namesWhatOverridesTheSupervisor() {
        var cfg = List.of("-Xmx4g");
        assertNotNull(ServerHeap.fixedBy(true, cfg, Map.of()));
        assertNull(ServerHeap.fixedBy(false, cfg, Map.of()), "the supervisor's -Xmx comes last on the command line");
        assertNull(ServerHeap.fixedBy(true, cfg, Map.of("JAVA_TOOL_OPTIONS", "-Dx=y -Xmx4g")));
        assertNotNull(ServerHeap.fixedBy(false, List.of(), Map.of("_JAVA_OPTIONS", "-Xmx4g")));
        assertNull(ServerHeap.fixedBy(true, List.of("-XX:MaxRAMPercentage=70"), Map.of()));
    }

    @Test
    void theServerInheritsTheMemoryOptionsOfItsSupervisorOnly() {
        var memory =
                List.of("-Xms1g", "-Xmx2g", "-XX:MaxRAMPercentage=70", "-XX:MaxDirectMemorySize=1g", "-XX:+UseZGC");
        var all = new java.util.ArrayList<>(memory);
        all.addAll(List.of(
                "-agentlib:jdwp=transport=dt_socket,address=5005",
                "-javaagent:agent.jar",
                "-Dcom.sun.management.jmxremote.port=9010",
                "-Xlog:gc:file=gc.log",
                "-XX:StartFlightRecording=filename=server.jfr"));
        assertEquals(memory, ServerSupervisor.memoryOptions(all));
    }

    @Test
    void theSizeLivesWithTheIdentityOfTheMember(@TempDir Path dir) throws Exception {
        assertEquals(
                dir, ServerHeap.directory(LegioConfig.builder().dataDir(dir).build()));
        assertNull(ServerHeap.directory(LegioConfig.builder().build()));
        assertNull(ServerHeap.directory(
                LegioConfig.builder().dataDir(dir).persistIdentity(false).build()));

        var heap = ServerHeap.of(() -> Map.of("LEGIO_DATA_DIR", dir.toString()));
        assertNull(heap.asked());
        heap.ask("8g");
        assertEquals("8g", heap.asked());
        assertNull(heap.kept());
        heap.keep();
        heap.keep();
        assertNull(heap.asked());
        assertEquals("8g", new ServerHeap(heap.file()).kept());
        heap.ask("1g");
        heap.drop();
        assertEquals("8g", heap.kept());
        Files.writeString(heap.file(), "8g -XX:OnError=date");
        assertNull(heap.kept(), "a file changed by hand gives a size or nothing");
    }
}

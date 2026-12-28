package io.fginc.legio.render;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.fginc.legio.api.Legio;
import io.fginc.legio.api.Observation;
import io.fginc.legio.operations.ComputeLines;
import io.fginc.legio.operations.MapLines;
import io.fginc.legio.operations.ServiceLines;
import java.lang.reflect.InvocationTargetException;
import java.net.URL;
import java.net.URLClassLoader;
import java.util.List;
import org.junit.jupiter.api.Test;

class RenderingTest {
    @Test
    void commandAndHttpViewsKeepTheSameBytes() {
        assertEquals("null", ServiceLines.quote(null));
        assertEquals("[\"a\\n\\t\\\"b\",\"é\"]", ServiceLines.set(List.of("a\n\t\"b", "é"), true));
        var page = new Observation.Listing(
                2L, 0, 1, true, Observation.Columns.KEYS, List.of(new Observation.MapRow("clé", null)));
        assertEquals("clé\n(next: --offset 1)", MapLines.page(page, false));
        assertEquals("{\"matched\":2,\"offset\":0,\"limit\":1,\"keys\":[\"clé\"]}", MapLines.page(page, true));
        var count = new io.fginc.legio.operations.BatchOperations.Count("j", 3);
        assertEquals("j count=3", ComputeLines.count(count, false));
        assertEquals("{\"id\":\"j\",\"count\":3}", ComputeLines.count(count, true));
        assertEquals("[1,2]", ComputeLines.join(List.of("[1]", "[]", "[2]"), true));
    }

    @Test
    void portableApiWorksAloneAndOnlyRenderingRequestsTheProvider() throws Exception {
        URL api = Legio.class.getProtectionDomain().getCodeSource().getLocation();
        try (var loader = new URLClassLoader(new URL[] {api}, ClassLoader.getPlatformClassLoader())) {
            Class<?> contract = loader.loadClass(Legio.class.getName());
            assertEquals(
                    "io.fginc.legio.api.LegioMap",
                    contract.getMethod("map", String.class).getReturnType().getName());
            assertThrows(ClassNotFoundException.class, () -> loader.loadClass(ServiceLines.class.getName()));
            assertThrows(ClassNotFoundException.class, () -> loader.loadClass(MapLines.class.getName()));
        }
        URL operations =
                ServiceLines.class.getProtectionDomain().getCodeSource().getLocation();
        try (var loader = new URLClassLoader(new URL[] {api, operations}, ClassLoader.getPlatformClassLoader())) {
            Class<?> services = loader.loadClass(ServiceLines.class.getName());
            var quote = services.getMethod("quote", String.class);
            var failure = assertThrows(InvocationTargetException.class, () -> quote.invoke(null, "value"));
            assertInstanceOf(IllegalStateException.class, failure.getCause());
            assertTrue(failure.getCause().getMessage().contains("legio-render"));
        }
    }
}

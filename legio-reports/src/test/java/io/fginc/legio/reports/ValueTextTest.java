package io.fginc.legio.reports;

import static org.junit.jupiter.api.Assertions.assertEquals;

import io.fginc.legio.spi.ValueRenderer;
import org.junit.jupiter.api.Test;

class ValueTextTest {
    @Test
    void descriptionsEscapeControlsButMapCellsRecoverOriginalStrings() {
        var renderer = ValueRenderer.require();
        var writer = renderer.writer();
        String original = "clé\n\r\t\b\f\"\\\u0000";
        writer.scalar(original);
        assertEquals("\"clé\\n\\r\\t\\u0008\\u000c\\\"\\\\\\u0000\"", writer.result());
        assertEquals(original, renderer.display(writer.result()));
        for (String text : java.util.List.of("Order[id=2]", "\"\\u0\"", "\"\\uXXXX\"", "\"\\z\"")) {
            assertEquals(text, renderer.display(text));
        }
    }
}

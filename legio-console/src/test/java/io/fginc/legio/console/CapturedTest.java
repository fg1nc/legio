package io.fginc.legio.console;

import static org.junit.jupiter.api.Assertions.assertEquals;

import java.util.List;
import org.junit.jupiter.api.Test;

class CapturedTest {
    @Test
    void keepsEmptyLinesWithEitherLineEnding() {
        Captured captured = new Captured();
        captured.out.println("SERVING\r\njournal\r\n\r\nrecovered\n");
        assertEquals(List.of("SERVING", "journal", "", "recovered", ""), captured.lines());
    }
}

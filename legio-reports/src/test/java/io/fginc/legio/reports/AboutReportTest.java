package io.fginc.legio.reports;

import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.List;
import org.junit.jupiter.api.Test;

class AboutReportTest {
    private static final String RELEASES = "[\"Notes de version\",\"https://github.com/fg1nc/legio/releases";

    @Test
    void aPublishedVersionLinksToItsOwnNotes() {
        for (String version : List.of("0.11.0", "0.11.0-RC1")) {
            String json = AboutReport.json(version).toString();
            assertTrue(json.contains(RELEASES + "/tag/v" + version + "\"]"), json);
        }
        for (String version : List.of("dev", "0.12.0-SNAPSHOT")) {
            String json = AboutReport.json(version).toString();
            assertTrue(json.contains(RELEASES + "\"]"), json);
        }
    }

    @Test
    void theRuntimeIsTheOneOfThisProcess() {
        String json = AboutReport.json("0.11.0").toString();
        assertTrue(json.contains("\"nativeExecutable\":false,\"java\":\"" + Runtime.version() + "\""), json);
        assertTrue(json.contains("\"system\":\"" + System.getProperty("os.name") + " "), json);
    }
}

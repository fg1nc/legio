package io.fginc.legio.cli;

import static org.junit.jupiter.api.Assertions.assertEquals;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class TrustFilesTest {
    private static final String EXE = java.io.File.separatorChar == '\\' ? "keytool.exe" : "keytool";

    @Test
    void theRunningJavaComesBeforeJavaHomeThenThePath(@TempDir Path dir) throws IOException {
        Path running = home(dir.resolve("running"));
        Path javaHome = home(dir.resolve("java-home"));
        String withoutTools = Files.createDirectory(dir.resolve("packaged")).toString();

        assertEquals(
                running.resolve("bin", EXE).toString(), TrustFiles.keytool(running.toString(), javaHome.toString()));
        assertEquals(javaHome.resolve("bin", EXE).toString(), TrustFiles.keytool(withoutTools, javaHome.toString()));
        // A native executable has no java.home.
        assertEquals(javaHome.resolve("bin", EXE).toString(), TrustFiles.keytool(null, javaHome.toString()));
        assertEquals(EXE, TrustFiles.keytool(null, null));
        assertEquals(EXE, TrustFiles.keytool("", ""));
    }

    private static Path home(Path dir) throws IOException {
        Path tool = Files.createDirectories(dir.resolve("bin")).resolve(EXE);
        Files.writeString(tool, "");
        tool.toFile().setExecutable(true);
        return dir;
    }
}

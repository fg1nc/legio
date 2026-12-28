package io.fginc.legio.python;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.attribute.PosixFilePermissions;
import java.util.List;
import java.util.Map;
import java.util.Set;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/** The Python process sees neither the node's secrets nor the node's working directory. */
class ArrowPythonTest {

    @Test
    void theChildKeepsOnlyTheVariablesItNeeds() {
        var kept = ArrowPython.childEnvironment(Map.of(
                "PATH", "/usr/bin",
                "LANG", "fr_FR.UTF-8",
                "LC_ALL", "C",
                "LEGIO_CLUSTER_SECRET", "s3cret",
                "LEGIO_HTTP_TOKEN", "t0ken",
                "AWS_SECRET_ACCESS_KEY", "k",
                "PYTHONPATH", "/tmp/evil"));
        assertEquals(Map.of("PATH", "/usr/bin", "LANG", "fr_FR.UTF-8", "LC_ALL", "C"), kept);
    }

    @Test
    void theInterpreterRunsIsolatedInItsOwnDirectory(@TempDir Path dir) throws Exception {
        assumeTrue(Files.isExecutable(Path.of("/bin/sh")), "needs a POSIX shell");
        // Stands for python3: records its first argument, its directory and its variables.
        Path fake = dir.resolve("python");
        Files.writeString(fake, "#!/bin/sh\n{ echo \"flag=$1\"; echo \"cwd=$(pwd -P)\"; env; } > \"$6\"\n");
        Files.setPosixFilePermissions(fake, PosixFilePermissions.fromString("rwx------"));
        String out = new String(
                new ArrowPython(fake.toString()).execute("result = table", new byte[0]), StandardCharsets.UTF_8);
        List<String> lines = out.lines().toList();
        assertEquals("flag=-I", lines.get(0));
        String cwd = lines.get(1).substring("cwd=".length());
        assertTrue(Path.of(cwd).getFileName().toString().startsWith("legio-arrow"), cwd);
        Set<String> allowed =
                Set.of("PATH", "HOME", "LANG", "TZ", "TMPDIR", "TEMP", "TMP", "PWD", "SHLVL", "_", "OLDPWD");
        for (String line : lines.subList(2, lines.size())) {
            int eq = line.indexOf('=');
            if (eq <= 0) continue;
            String name = line.substring(0, eq);
            assertTrue(allowed.contains(name) || name.startsWith("LC_"), "variable passed to Python: " + name);
        }
    }
}

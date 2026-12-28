package io.fginc.legio.server;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.fginc.legio.reports.SecretFiles;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class SecretFilesTest {

    @Test
    void aFileVariableSetsTheVariableItNames(@TempDir Path dir) throws Exception {
        Path secret = Files.writeString(dir.resolve("secret"), "a-cluster-secret-of-32-characters\n");
        Path clients = Files.writeString(
                dir.resolve("clients"), "desk:token-0123456789abcdef:read=a\nops:token-fedcba9876543210:rw=b\n");
        var env = SecretFiles.resolve(Map.of(
                "LEGIO_CLUSTER_SECRET_FILE",
                secret.toString(),
                "LEGIO_HTTP_CLIENTS_FILE",
                clients.toString(),
                "LEGIO_PORT",
                "5701",
                "OTHER_FILE",
                "/nowhere"));
        assertEquals("a-cluster-secret-of-32-characters", env.get("LEGIO_CLUSTER_SECRET"));
        assertEquals(
                "desk:token-0123456789abcdef:read=a\nops:token-fedcba9876543210:rw=b", env.get("LEGIO_HTTP_CLIENTS"));
        assertFalse(env.containsKey("LEGIO_CLUSTER_SECRET_FILE"));
        assertEquals("5701", env.get("LEGIO_PORT"));
        assertEquals("/nowhere", env.get("OTHER_FILE"), "only LEGIO_ variables");
        // The HTTP security reads the resolved clients.
        assertTrue(HttpSecurity.fromEnvironment(env).authenticator() != null);
    }

    @Test
    void bothFormsOrAnUnreadableFileStopTheStartWithoutShowingTheSecret(@TempDir Path dir) throws Exception {
        Path secret = Files.writeString(dir.resolve("secret"), "never-in-a-message");
        var both = assertThrows(
                IllegalArgumentException.class,
                () -> SecretFiles.resolve(
                        Map.of("LEGIO_HTTP_TOKEN", "never-in-a-message", "LEGIO_HTTP_TOKEN_FILE", secret.toString())));
        assertFalse(both.getMessage().contains("never-in-a-message"), both.getMessage());
        var missing = assertThrows(
                IllegalArgumentException.class,
                () -> SecretFiles.resolve(
                        Map.of("LEGIO_HTTP_TOKEN_FILE", dir.resolve("missing").toString())));
        assertTrue(missing.getMessage().startsWith("LEGIO_HTTP_TOKEN_FILE: cannot read"), missing.getMessage());
    }

    @Test
    void anEmptyCredentialStopsTheStartInsteadOfOpeningTheApi(@TempDir Path dir) throws Exception {
        Path empty = Files.writeString(dir.resolve("empty"), "");
        Path newline = Files.writeString(dir.resolve("newline"), "\n");
        for (var env : List.of(
                Map.of("LEGIO_HTTP_TOKEN", ""),
                Map.of("LEGIO_HTTP_TOKEN", "   "),
                Map.of("LEGIO_HTTP_CLIENTS", ""),
                Map.of("LEGIO_HTTP_TOKEN_FILE", empty.toString()),
                Map.of("LEGIO_HTTP_TOKEN_FILE", newline.toString()),
                Map.of("LEGIO_HTTP_CLIENTS_FILE", empty.toString()),
                Map.of("LEGIO_HTTP_TOKEN_FILE", " "))) {
            var refused = assertThrows(
                    IllegalArgumentException.class,
                    () -> HttpSecurity.fromEnvironment(SecretFiles.resolve(env)),
                    env.toString());
            assertTrue(refused.getMessage().contains("empty"), refused.getMessage());
        }
        assertNull(HttpSecurity.fromEnvironment(Map.of()).authenticator(), "no credential at all: open, as before");
    }

    @Test
    void jmxIsOffUnlessAskedFor() {
        assertFalse(LegioServer.jmx(null));
        assertFalse(LegioServer.jmx("false"));
        assertTrue(LegioServer.jmx(" TRUE "));
        var refused = assertThrows(IllegalArgumentException.class, () -> LegioServer.jmx("yes"));
        assertTrue(refused.getMessage().contains("LEGIO_JMX"), refused.getMessage());
    }
}

package io.fginc.legio.examples.security;

import io.fginc.legio.server.testing.ServerExtensionContract;
import java.nio.file.Path;
import java.util.Map;
import org.junit.jupiter.api.io.TempDir;

class BadgeExtensionTest extends ServerExtensionContract {
    @TempDir
    Path dir;

    @Override
    protected String name() {
        return "badges";
    }

    @Override
    protected Map<String, String> environment() {
        return Map.of(
                "BADGES",
                "alice=badge-de-test-1",
                "BADGES_AUDIT",
                dir.resolve("audit").toString());
    }
}

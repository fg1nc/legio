package io.fginc.legio.internal.node;

import java.io.IOException;
import java.io.InputStream;
import java.io.UncheckedIOException;
import java.time.Instant;
import java.util.Optional;
import java.util.Properties;

final class BuildInfo {
    private BuildInfo() {}

    /** From the jar manifest; {@code dev} when running from classes (IDE, tests). */
    static String version() {
        String version = BuildInfo.class.getPackage().getImplementationVersion();
        return version != null ? version : "dev";
    }

    /** From {@code build.properties}, which only the jar holds; empty without the jar (IDE, native image). */
    static Optional<Instant> buildTime() {
        try (InputStream in = BuildInfo.class.getResourceAsStream("build.properties")) {
            if (in == null) return Optional.empty();
            Properties build = new Properties();
            build.load(in);
            return Optional.of(Instant.parse(build.getProperty("time")));
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }
}

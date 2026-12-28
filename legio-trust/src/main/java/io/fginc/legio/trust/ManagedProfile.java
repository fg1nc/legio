package io.fginc.legio.trust;

import io.fginc.legio.spi.PeerDirectoryProvider;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Properties;

/// The local files written by cluster init/join. Never expose the properties or log their values.
final class ManagedProfile implements PeerDirectoryProvider.Profile {
    private final Path directory;
    private final Properties config = new Properties();

    ManagedProfile(Path directory) throws IOException {
        this.directory = directory;
        try (var input = Files.newInputStream(directory.resolve("node.properties"))) {
            config.load(input);
        }
        for (String key : List.of("password", "secret", "id", "host", "authority", "lease", "fingerprint")) {
            if (config.getProperty(key, "").isBlank()) throw new IOException("Incomplete trust profile: " + key);
        }
    }

    @Override
    public Path keyStore() {
        return directory.resolve("node.p12");
    }

    @Override
    public Path trustStore() {
        return directory.resolve("trust.p12");
    }

    @Override
    public char[] password() {
        return config.getProperty("password").toCharArray();
    }

    @Override
    public String clusterSecret() {
        return config.getProperty("secret");
    }

    @Override
    public String id() {
        return config.getProperty("id");
    }

    @Override
    public String host() {
        return config.getProperty("host");
    }

    String lease() {
        return config.getProperty("lease");
    }

    String fingerprint() {
        return config.getProperty("fingerprint");
    }

    String authority() {
        return config.getProperty("authority");
    }
}

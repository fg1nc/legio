package io.fginc.legio.trust;

import io.fginc.legio.spi.PeerDirectoryProvider;
import java.io.IOException;
import java.nio.file.Path;

/// A directory per managed member. Only the authority named and pinned by its profile may approve links.
public final class ManagedTrust implements PeerDirectoryProvider {
    @Override
    public Profile profile(Path directory) throws IOException {
        return new ManagedProfile(directory);
    }

    @Override
    public Directory open(Path profile) throws IOException {
        return new PeerDirectory(profile);
    }
}

package io.fginc.legio.spi;

import java.io.IOException;
import java.nio.file.Path;
import javax.net.ssl.SSLSocket;

/// Authorization of authenticated peers on a managed member. Ordinary TLS does not use this service.
@FunctionalInterface
public interface PeerDirectoryProvider {
    /// Local settings for an approved member. The member controls transport policy.
    interface Profile {
        Path keyStore();

        Path trustStore();
        /// A fresh copy of the password shared by both stores.
        char[] password();

        String clusterSecret();

        String id();

        String host();
    }

    /// Read and validate all required fields before configuring the member.
    default Profile profile(Path directory) throws IOException {
        throw new IOException("This trust provider cannot read managed profiles");
    }

    /// Require exactly one provider for a managed member.
    static PeerDirectoryProvider load() {
        return Providers.require(PeerDirectoryProvider.class, "legio-trust");
    }

    /// Opens a directory after checking the local member's authorization.
    Directory open(Path profile) throws IOException;

    /// A profile must never fall back to unauthorised connections if its provider is missing.
    static Directory managed(Path profile) throws IOException {
        try {
            return java.util.Objects.requireNonNull(load().open(profile));
        } catch (IllegalStateException e) {
            throw new IOException(e.getMessage(), e);
        }
    }

    /// The current permissions shared by this member's links.
    interface Directory {
        /// Returns the identity authenticated by an established TLS session.
        String fingerprint(SSLSocket socket) throws IOException;
        /// Checks the current authorization and lease on each use of the connection.
        boolean allows(String fingerprint);
        /// Refreshes the directory and asks the transport to close revoked links until interrupted.
        void monitor(Runnable enforce);
    }
}

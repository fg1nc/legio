package io.fginc.legio.spi;

import java.nio.file.Path;
import java.security.GeneralSecurityException;
import java.security.KeyStore;

/// Decodes one stable snapshot of PEM files. PKCS12 configurations do not use this service.
@FunctionalInterface
public interface PemProvider {
    /// The member's key (empty password) and the trusted certificates, both in memory.
    record Stores(KeyStore keys, KeyStore trusted) {}

    /// Decode the supplied bytes without retaining, modifying or re-reading them. Paths are for
    /// diagnostics only. A null authority path identifies a server-only certificate.
    Stores decode(Path certificate, byte[] chain, Path key, byte[] privateKey, Path authorities, byte[] bundle)
            throws GeneralSecurityException;

    /// Require exactly one decoder when PEM was selected.
    static PemProvider load() {
        return Providers.require(PemProvider.class, "legio-pem");
    }
}

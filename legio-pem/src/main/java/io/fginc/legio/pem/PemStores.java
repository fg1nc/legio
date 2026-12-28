package io.fginc.legio.pem;

import io.fginc.legio.spi.PemProvider;
import java.io.IOException;
import java.nio.file.Path;
import java.security.GeneralSecurityException;
import java.security.KeyStore;

/// The identity and trusted authorities of a single snapshot, never written to disk.
public final class PemStores implements PemProvider {
    @Override
    public Stores decode(Path certificate, byte[] chain, Path key, byte[] privateKey, Path authorities, byte[] bundle)
            throws GeneralSecurityException {
        var certificates = Pem.certificates(certificate, chain);
        var identity = Pem.privateKey(key, privateKey, certificates[0].getPublicKey());
        KeyStore keys = empty();
        keys.setKeyEntry("node", identity, new char[0], certificates);

        KeyStore trusted = empty();
        if (authorities == null) {
            trusted.setCertificateEntry("ca-0", certificates[0]);
        } else {
            var roots = Pem.certificates(authorities, bundle);
            for (int i = 0; i < roots.length; i++) {
                trusted.setCertificateEntry("ca-" + i, roots[i]);
            }
        }
        return new Stores(keys, trusted);
    }

    private static KeyStore empty() throws GeneralSecurityException {
        try {
            KeyStore store = KeyStore.getInstance("PKCS12");
            store.load(null, null);
            return store;
        } catch (IOException e) {
            throw new GeneralSecurityException(e);
        }
    }
}

package io.fginc.legio;

import io.fginc.legio.api.LegioException;
import java.security.GeneralSecurityException;
import java.security.KeyStore;
import java.security.PrivateKey;
import java.security.Signature;
import java.security.cert.Certificate;
import java.security.cert.X509Certificate;
import java.security.spec.MGF1ParameterSpec;
import java.security.spec.PSSParameterSpec;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.Comparator;
import java.util.List;
import javax.net.ssl.KeyManagerFactory;
import javax.net.ssl.SSLContext;
import javax.net.ssl.TrustManager;
import javax.net.ssl.TrustManagerFactory;
import javax.net.ssl.X509TrustManager;

/**
 * The key, certificate and trusted authorities read from the stores of a {@link TlsConfig} at one
 * moment. Immutable: {@link TlsConfig#load} reads the files again.
 */
public final class TlsMaterial {

    private record Identity(PrivateKey key, X509Certificate[] chain) {}

    private final TlsConfig source;
    private final byte[][] files;
    private final List<Identity> identities = new ArrayList<>();
    private final TrustManager[] trust;
    private final SSLContext context;

    /** {@code files} are the bytes {@code keys} and {@code trusted} were read from. */
    TlsMaterial(TlsConfig source, byte[][] files, KeyStore keys, char[] password, KeyStore trusted)
            throws GeneralSecurityException {
        this.source = source;
        this.files = files;
        for (String alias : Collections.list(keys.aliases())) {
            if (keys.isKeyEntry(alias)
                    && keys.getKey(alias, password) instanceof PrivateKey key
                    && keys.getCertificate(alias) instanceof X509Certificate) {
                Certificate[] chain = keys.getCertificateChain(alias);
                identities.add(new Identity(key, Arrays.copyOf(chain, chain.length, X509Certificate[].class)));
            }
        }
        if (identities.isEmpty()) {
            throw new LegioException("TLS key store " + source.keyStore() + " holds no private key");
        }
        KeyManagerFactory kmf = KeyManagerFactory.getInstance(KeyManagerFactory.getDefaultAlgorithm());
        kmf.init(keys, password);
        TrustManagerFactory tmf = TrustManagerFactory.getInstance(TrustManagerFactory.getDefaultAlgorithm());
        tmf.init(trusted);
        this.trust = tmf.getTrustManagers();
        this.context = SSLContext.getInstance("TLSv1.3");
        context.init(kmf.getKeyManagers(), trust, null);
    }

    boolean from(TlsConfig config, byte[][] contents) {
        return source == config && Arrays.deepEquals(files, contents);
    }

    /// {@return the TLS context made of this key and these authorities}
    public SSLContext context() {
        return context;
    }

    /// {@return the certificate presented to the peers; the first one to expire when the key store holds
    /// several keys}
    public X509Certificate certificate() {
        return identities.stream()
                .map(i -> i.chain()[0])
                .min(Comparator.comparing(X509Certificate::getNotAfter))
                .orElseThrow();
    }

    /// Checks what a running member requires before it replaces its material: every certificate of the key
    /// store is valid now, goes with its private key, and is accepted by the trust store next to it.
    ///
    /// @param member whether the certificate is also presented to servers, as between members; `false`
    ///     for a certificate that only identifies a server
    /// @throws LegioException naming the store and the problem, never a password or a key
    public void check(boolean member) {
        for (Identity identity : identities) {
            X509Certificate certificate = identity.chain()[0];
            String name = name(certificate);
            try {
                certificate.checkValidity();
            } catch (GeneralSecurityException e) {
                throw new LegioException(
                        name + " is valid from "
                                + certificate.getNotBefore().toInstant() + " to "
                                + certificate.getNotAfter().toInstant() + ", not now",
                        e);
            }
            checkKey(identity);
            for (TrustManager manager : trust) {
                try {
                    if (manager instanceof X509TrustManager x509) {
                        x509.checkServerTrusted(identity.chain(), "UNKNOWN");
                        if (member) x509.checkClientTrusted(identity.chain(), "UNKNOWN");
                    }
                } catch (GeneralSecurityException | RuntimeException e) {
                    throw new LegioException(
                            name + " is not accepted by the trust store " + source.trustStore() + ": " + e.getMessage(),
                            e);
                }
            }
        }
    }

    /** Refuses a certificate that does not go with its private key. */
    void checkKeys() {
        identities.forEach(this::checkKey);
    }

    private void checkKey(Identity identity) {
        if (!matches(identity.key(), identity.chain()[0])) {
            throw new LegioException(name(identity.chain()[0]) + " does not match its private key");
        }
    }

    private String name(X509Certificate certificate) {
        return "TLS certificate " + certificate.getSubjectX500Principal() + " of " + source.keyStore();
    }

    /** Signs with the key and verifies with the certificate. */
    private static boolean matches(PrivateKey key, X509Certificate certificate) {
        try {
            Signature signature = Signature.getInstance(
                    switch (key.getAlgorithm()) {
                        case "RSA" -> "SHA256withRSA";
                        case "EC" -> "SHA256withECDSA";
                        default -> key.getAlgorithm();
                    });
            if (key.getAlgorithm().equals("RSASSA-PSS")) {
                signature.setParameter(new PSSParameterSpec("SHA-256", "MGF1", MGF1ParameterSpec.SHA256, 32, 1));
            }
            byte[] sample = {'l', 'e', 'g', 'i', 'o'};
            signature.initSign(key);
            signature.update(sample);
            byte[] signed = signature.sign();
            signature.initVerify(certificate.getPublicKey());
            signature.update(sample);
            return signature.verify(signed);
        } catch (GeneralSecurityException e) {
            return false; // another algorithm or another key size: not a pair
        }
    }
}

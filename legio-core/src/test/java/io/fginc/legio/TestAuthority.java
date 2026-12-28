package io.fginc.legio;

import static io.fginc.legio.TestCertificates.PASSWORD;
import static io.fginc.legio.TestCertificates.keytool;

import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.security.GeneralSecurityException;
import java.security.KeyStore;
import java.security.cert.Certificate;
import java.security.cert.CertificateFactory;
import java.util.UUID;
import java.util.stream.Stream;

/**
 * A certificate authority for the tests that replace certificates: issues key stores and writes trust
 * stores of several authorities. Everything goes to the directory given, a temporary one, and has the
 * password {@link TestCertificates#PASSWORD}.
 */
public final class TestAuthority {

    private final Path dir;
    private final String name;
    private final Path store;

    public TestAuthority(Path dir, String name) throws IOException {
        this.dir = dir;
        this.name = name;
        this.store = dir.resolve("authority-" + name + ".p12");
        keytool(
                dir,
                args(
                        "-genkeypair -alias ca -keyalg EC -groupname secp256r1 -validity 3650",
                        store,
                        "-dname",
                        "CN=" + name,
                        "-ext",
                        "bc:c"));
    }

    /** An intermediate authority signed by {@code root}. */
    public TestAuthority(Path dir, String name, TestAuthority root) throws IOException {
        this(dir, name);
        Path request = dir.resolve(name + ".csr");
        Path signed = dir.resolve(name + ".pem");
        keytool(dir, args("-certreq -alias ca", store, "-file", request.toString()));
        keytool(
                dir,
                args(
                        "-gencert -alias ca -rfc -ext bc:c",
                        root.store,
                        "-infile",
                        request.toString(),
                        "-outfile",
                        signed.toString()));
        Path top = dir.resolve(name + ".root");
        keytool(dir, args("-exportcert -alias ca -rfc", root.store, "-file", top.toString()));
        keytool(dir, args("-importcert -noprompt -alias root", store, "-file", top.toString()));
        keytool(dir, args("-importcert -noprompt -alias ca", store, "-file", signed.toString()));
    }

    /** A key store for 127.0.0.1 and localhost, valid 90 days from now. */
    public Path issue(String commonName) throws IOException {
        return issue(commonName, "-0d", 90);
    }

    /** A key store for 127.0.0.1 and localhost; {@code start} as for keytool, {@code -10d} for ten days ago. */
    public Path issue(String commonName, String start, int days) throws IOException {
        return issue(commonName, start, days, "-keyalg EC -groupname secp256r1");
    }

    /** The same with a key of another kind, as options of keytool. */
    Path issue(String commonName, String start, int days, String algorithm) throws IOException {
        String id = commonName + "-" + UUID.randomUUID();
        Path keys = dir.resolve(id + ".p12");
        Path request = dir.resolve(id + ".csr");
        Path signed = dir.resolve(id + ".pem");
        keytool(dir, args("-genkeypair -alias node " + algorithm, keys, "-dname", "CN=" + commonName));
        keytool(dir, args("-certreq -alias node", keys, "-file", request.toString()));
        keytool(
                dir,
                args(
                        "-gencert -alias ca -rfc -ext san=ip:127.0.0.1,dns:localhost",
                        store,
                        "-startdate",
                        start,
                        "-validity",
                        "" + days,
                        "-infile",
                        request.toString(),
                        "-outfile",
                        signed.toString()));
        // Install the signed reply directly instead of starting three more keytool processes.
        // As before, trust comes only from the separate trust store. The issuer may be an intermediate.
        change(keys, k -> {
            Certificate issuer = load(store).getCertificate("ca");
            Certificate leaf;
            try (InputStream in = Files.newInputStream(signed)) {
                leaf = CertificateFactory.getInstance("X.509").generateCertificate(in);
            }
            leaf.verify(issuer.getPublicKey());
            if (!leaf.getPublicKey().equals(k.getCertificate("node").getPublicKey())) {
                throw new GeneralSecurityException("Certificate reply for another key");
            }
            k.setKeyEntry("node", k.getKey("node", PASSWORD), PASSWORD, new Certificate[] {leaf, issuer});
        });
        return keys;
    }

    /** A trust store holding these authorities. */
    public static Path trust(Path dir, TestAuthority... authorities) throws IOException {
        Path trust = dir.resolve("trust-" + UUID.randomUUID() + ".p12");
        change(trust, k -> {
            for (TestAuthority a : authorities) {
                k.setCertificateEntry(a.name, load(a.store).getCertificate("ca"));
            }
        });
        return trust;
    }

    /** The private key of {@code keys} with the certificate of {@code certificate}. */
    public static Path mismatched(Path dir, Path keys, Path certificate) throws IOException {
        Path mixed = dir.resolve("mixed-" + UUID.randomUUID() + ".p12");
        change(mixed, k -> {
            Certificate[] chain = load(certificate).getCertificateChain("node");
            k.setKeyEntry("node", load(keys).getKey("node", PASSWORD), PASSWORD, chain);
        });
        return mixed;
    }

    /** Puts {@code from} in place of {@code to} in one step, as a careful operator does. */
    public static void install(Path from, Path to) throws IOException {
        Path next = to.resolveSibling(to.getFileName() + ".next");
        Files.copy(from, next, StandardCopyOption.REPLACE_EXISTING);
        Files.move(next, to, StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING);
    }

    private interface Change {
        void apply(KeyStore store) throws GeneralSecurityException, IOException;
    }

    static KeyStore load(Path path) throws GeneralSecurityException, IOException {
        KeyStore store = KeyStore.getInstance("PKCS12");
        if (Files.exists(path)) {
            try (InputStream in = Files.newInputStream(path)) {
                store.load(in, PASSWORD);
            }
        } else {
            store.load(null, null);
        }
        return store;
    }

    private static void change(Path path, Change change) throws IOException {
        try {
            KeyStore store = load(path);
            change.apply(store);
            try (OutputStream out = Files.newOutputStream(path)) {
                store.store(out, PASSWORD);
            }
        } catch (GeneralSecurityException e) {
            throw new IOException(e);
        }
    }

    /** {@code options}, separated by spaces, then the store and {@code more}, taken as they are. */
    private static String[] args(String options, Path store, String... more) {
        return Stream.of(options.split(" "), new String[] {"-keystore", store.toString()}, more)
                .flatMap(Stream::of)
                .toArray(String[]::new);
    }
}

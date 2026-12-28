package io.fginc.legio;

import java.io.File;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.stream.Stream;

/**
 * Test-only PKCS12 stores, generated with the JDK's {@code keytool} into a temporary directory the
 * first time they are asked for, and deleted when the JVM exits. Nothing is committed: every run
 * has fresh keys, valid two days.
 *
 * <ul>
 *   <li>{@link #trustStore()}: the certificate of a test cluster CA</li>
 *   <li>{@link #node()}: a key signed by that CA, naming {@code 127.0.0.1} and {@code localhost}</li>
 *   <li>{@link #unnamedNode()}: a key signed by that CA, naming neither (for hostname checks)</li>
 *   <li>{@link #rogueNode()}: a self-signed key the CA never signed</li>
 * </ul>
 * Every store has the password {@link #PASSWORD}.
 */
public final class TestCertificates {

    public static final char[] PASSWORD = "test-only".toCharArray();

    private static final class Holder {
        static final TestCertificates INSTANCE = generate();
    }

    private final Path dir;

    private TestCertificates(Path dir) {
        this.dir = dir;
    }

    /** The stores of this JVM, generated on first use. */
    public static TestCertificates get() {
        return Holder.INSTANCE;
    }

    public Path trustStore() {
        return dir.resolve("trust.p12");
    }

    public Path node() {
        return dir.resolve("node.p12");
    }

    public Path unnamedNode() {
        return dir.resolve("unnamed.p12");
    }

    public Path rogueNode() {
        return dir.resolve("rogue.p12");
    }

    /** TLS with the CA-signed node key, trusting the test CA. */
    public TlsConfig tls() {
        return tls(node(), TlsConfig.PeerVerification.CERTIFICATE_AUTHORITY);
    }

    /** TLS with {@code keyStore}, trusting the test CA. */
    public TlsConfig tls(Path keyStore, TlsConfig.PeerVerification verification) {
        return TlsConfig.builder()
                .keyStore(keyStore, PASSWORD)
                .trustStore(trustStore(), PASSWORD)
                .peerVerification(verification)
                .build();
    }

    private static TestCertificates generate() {
        try {
            Path dir = Files.createTempDirectory("legio-test-certs");
            Runtime.getRuntime().addShutdownHook(new Thread(() -> delete(dir)));
            TestCertificates c = new TestCertificates(dir);
            Path ca = dir.resolve("ca.p12");
            Path caPem = dir.resolve("ca.pem");
            keytool(
                    dir,
                    "-genkeypair",
                    "-alias",
                    "ca",
                    "-keyalg",
                    "EC",
                    "-groupname",
                    "secp256r1",
                    "-dname",
                    "CN=Legio test CA",
                    "-ext",
                    "bc:c",
                    "-validity",
                    "2",
                    "-keystore",
                    ca.toString());
            keytool(dir, "-exportcert", "-alias", "ca", "-rfc", "-file", caPem.toString(), "-keystore", ca.toString());
            keytool(
                    dir,
                    "-importcert",
                    "-noprompt",
                    "-alias",
                    "ca",
                    "-file",
                    caPem.toString(),
                    "-keystore",
                    c.trustStore().toString());
            signed(dir, ca, caPem, c.node(), "legio-node", "san=ip:127.0.0.1,dns:localhost");
            signed(dir, ca, caPem, c.unnamedNode(), "legio-unnamed", "san=dns:elsewhere.invalid");
            keytool(
                    dir,
                    "-genkeypair",
                    "-alias",
                    "rogue",
                    "-keyalg",
                    "EC",
                    "-groupname",
                    "secp256r1",
                    "-dname",
                    "CN=rogue",
                    "-ext",
                    "san=ip:127.0.0.1,dns:localhost",
                    "-validity",
                    "2",
                    "-keystore",
                    c.rogueNode().toString());
            return c;
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    /** A key store holding a key signed by the CA, with the CA certificate as its chain. */
    private static void signed(Path dir, Path ca, Path caPem, Path store, String name, String san) throws IOException {
        Path csr = dir.resolve(name + ".csr");
        Path pem = dir.resolve(name + ".pem");
        keytool(
                dir,
                "-genkeypair",
                "-alias",
                "node",
                "-keyalg",
                "EC",
                "-groupname",
                "secp256r1",
                "-dname",
                "CN=" + name,
                "-validity",
                "2",
                "-keystore",
                store.toString());
        keytool(dir, "-certreq", "-alias", "node", "-file", csr.toString(), "-keystore", store.toString());
        keytool(
                dir,
                "-gencert",
                "-alias",
                "ca",
                "-infile",
                csr.toString(),
                "-outfile",
                pem.toString(),
                "-rfc",
                "-ext",
                san,
                "-validity",
                "2",
                "-keystore",
                ca.toString());
        keytool(
                dir,
                "-importcert",
                "-noprompt",
                "-alias",
                "ca",
                "-file",
                caPem.toString(),
                "-keystore",
                store.toString());
        keytool(dir, "-importcert", "-alias", "node", "-file", pem.toString(), "-keystore", store.toString());
    }

    static void keytool(Path dir, String... args) throws IOException {
        List<String> command = new ArrayList<>();
        command.add(Path.of(System.getProperty("java.home"), "bin", "keytool").toString());
        command.addAll(List.of(args));
        command.addAll(List.of("-storetype", "PKCS12", "-storepass", new String(PASSWORD)));
        if (List.of(args).contains("-genkeypair") || List.of(args).contains("-importcert")) {
            command.addAll(List.of("-keypass", new String(PASSWORD)));
        }
        Process process = new ProcessBuilder(command)
                .directory(dir.toFile())
                .redirectErrorStream(true)
                .start();
        try {
            String output = new String(process.getInputStream().readAllBytes(), StandardCharsets.UTF_8);
            if (process.waitFor() != 0) {
                throw new IOException("keytool " + String.join(" ", args) + " failed: " + output);
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IOException("interrupted", e);
        }
    }

    private static void delete(Path dir) {
        try (Stream<Path> files = Files.walk(dir)) {
            files.sorted(Comparator.reverseOrder()).map(Path::toFile).forEach(File::delete);
        } catch (IOException ignored) {
            // temporary directory: the system cleans it eventually
        }
    }
}

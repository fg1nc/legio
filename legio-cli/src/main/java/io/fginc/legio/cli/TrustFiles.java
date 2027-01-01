package io.fginc.legio.cli;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.net.URI;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.attribute.PosixFilePermissions;
import java.security.GeneralSecurityException;
import java.security.KeyStore;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.security.SecureRandom;
import java.security.cert.CertificateFactory;
import java.security.cert.X509Certificate;
import java.util.ArrayList;
import java.util.Base64;
import java.util.HexFormat;
import java.util.List;
import java.util.Properties;
import java.util.concurrent.TimeUnit;
import javax.net.ssl.SSLContext;
import javax.net.ssl.TrustManagerFactory;

/// Private, per-machine PKCS12 stores. Only a public CSR leaves the joining machine.
final class TrustFiles {
    private TrustFiles() {}

    static String random() {
        byte[] value = new byte[32];
        new SecureRandom().nextBytes(value);
        return HexFormat.of().formatHex(value);
    }

    static String digest(byte[] bytes) {
        try {
            return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(bytes));
        } catch (NoSuchAlgorithmException impossible) {
            throw new IllegalStateException(impossible);
        }
    }

    static void mkdir(Path path) throws IOException {
        if (path.getFileSystem().supportedFileAttributeViews().contains("posix")) {
            Files.createDirectory(
                    path, PosixFilePermissions.asFileAttribute(PosixFilePermissions.fromString("rwx------")));
        } else {
            Files.createDirectory(path);
        }
    }

    static Properties load(Path path) throws IOException {
        var p = new Properties();
        try (var in = Files.newInputStream(path)) {
            p.load(in);
        }
        return p;
    }

    static byte[] encode(Properties p) throws IOException {
        var buffer = new ByteArrayOutputStream();
        p.store(buffer, null);
        return buffer.toByteArray();
    }

    static void save(Path path, Properties p, boolean replace) throws IOException {
        Path tmp = Files.createTempFile(path.toAbsolutePath().getParent(), ".legio-", ".tmp");
        try {
            Files.write(tmp, encode(p));
            if (replace) Files.move(tmp, path, StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING);
            else Files.move(tmp, path);
        } finally {
            Files.deleteIfExists(tmp);
        }
    }

    static String blob(Path path) throws IOException {
        return Base64.getEncoder().encodeToString(Files.readAllBytes(path));
    }

    static X509Certificate certificate(String encoded) throws IOException {
        try {
            var cert = (X509Certificate) CertificateFactory.getInstance("X.509")
                    .generateCertificate(
                            new ByteArrayInputStream(Base64.getDecoder().decode(encoded)));
            cert.checkValidity();
            return cert;
        } catch (GeneralSecurityException ex) {
            throw new IOException("Invalid or expired certificate", ex);
        }
    }

    static SSLContext pinned(String encoded) throws IOException {
        try {
            var store = KeyStore.getInstance("PKCS12");
            store.load(null, null);
            store.setCertificateEntry("authority", certificate(encoded));
            var factory = TrustManagerFactory.getInstance(TrustManagerFactory.getDefaultAlgorithm());
            factory.init(store);
            var context = SSLContext.getInstance("TLSv1.3");
            context.init(null, factory.getTrustManagers(), null);
            return context;
        } catch (GeneralSecurityException e) {
            throw new IOException("Invalid authority identity", e);
        }
    }

    static String host(String host) {
        if (host == null || !host.matches("[A-Za-z0-9][A-Za-z0-9.-]{0,251}[A-Za-z0-9]|[A-Za-z0-9]"))
            throw new IllegalArgumentException("Expected an IPv4 address or DNS name");
        return host;
    }

    static String id(String id) {
        if (id == null || !id.matches("[A-Za-z0-9][A-Za-z0-9_-]{0,62}"))
            throw new IllegalArgumentException("Expected a member name (letters, digits, _ or -)");
        return id;
    }

    static String san(String host) {
        return "SAN=" + (host(host).matches("[0-9.]+") ? "ip:" : "dns:") + host;
    }

    /**
     * The keytool of the first of {@code homes} that has one, or else of the PATH. The running Java comes
     * first: JAVA_HOME may be older. A native executable and the packages with their own Java have none.
     */
    static String keytool(String... homes) {
        String exe = java.io.File.separatorChar == '\\' ? "keytool.exe" : "keytool";
        for (String home : homes) {
            if (home == null || home.isBlank()) continue;
            Path bin = Path.of(home, "bin", exe);
            if (Files.isExecutable(bin)) return bin.toString();
        }
        return exe;
    }

    static void key(Path store, String password, String... args) throws IOException {
        var command = new ArrayList<>(List.of(keytool(System.getProperty("java.home"), System.getenv("JAVA_HOME"))));
        command.addAll(List.of(args));
        command.addAll(List.of(
                "-keystore",
                store.toAbsolutePath().toString(),
                "-storetype",
                "PKCS12",
                "-storepass:env",
                "LEGIO_STORE_PASS"));
        var pb = new ProcessBuilder(command).redirectErrorStream(true).redirectOutput(ProcessBuilder.Redirect.DISCARD);
        pb.environment().put("LEGIO_STORE_PASS", password);
        var child = pb.start();
        try {
            child.getOutputStream().close();
            if (!child.waitFor(30, TimeUnit.SECONDS) || child.exitValue() != 0)
                throw new IOException("keytool failed during " + args[0] + " (JDK 25 required)");
        } catch (InterruptedException stopped) {
            Thread.currentThread().interrupt();
            throw new IOException("Certificate operation interrupted", stopped);
        } finally {
            if (child.isAlive()) child.destroyForcibly();
        }
    }

    static byte[] request(Path folder, String password, String name) throws IOException {
        mkdir(folder);
        Path ks = folder.resolve("node.p12");
        key(
                ks,
                password,
                "-genkeypair",
                "-alias",
                "member",
                "-keyalg",
                "EC",
                "-groupname",
                "secp256r1",
                "-dname",
                "CN=" + id(name));
        Path csr = folder.resolve("node.csr");
        key(ks, password, "-certreq", "-alias", "member", "-file", csr.toString());
        return Files.readAllBytes(csr);
    }

    static void install(Path folder, String password, Properties issued, String authority, String pin)
            throws IOException {
        Path ca = folder.resolve("ca.der");
        Path cert = folder.resolve("member.der");
        Path ks = folder.resolve("node.p12");
        Files.write(ca, Base64.getDecoder().decode(issued.getProperty("ca")));
        Files.write(cert, Base64.getDecoder().decode(issued.getProperty("certificate")));
        Files.write(folder.resolve("authority.der"), Base64.getDecoder().decode(pin));
        key(folder.resolve("trust.p12"), password, "-importcert", "-noprompt", "-alias", "ca", "-file", ca.toString());
        key(ks, password, "-importcert", "-noprompt", "-alias", "ca", "-file", ca.toString());
        key(ks, password, "-importcert", "-alias", "member", "-file", cert.toString());
        var profile = new Properties();
        for (String field : List.of("id", "host", "lease", "secret"))
            profile.setProperty(field, issued.getProperty(field));
        profile.setProperty("password", password);
        profile.setProperty("fingerprint", digest(Files.readAllBytes(cert)));
        profile.setProperty("authority", URI.create(authority).toString());
        save(folder.resolve("node.properties"), profile, false);
    }
}

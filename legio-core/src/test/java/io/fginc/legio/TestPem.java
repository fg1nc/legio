package io.fginc.legio;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.security.GeneralSecurityException;
import java.security.KeyStore;
import java.security.PrivateKey;
import java.security.cert.Certificate;
import java.security.cert.X509Certificate;
import java.security.interfaces.ECPrivateKey;
import java.util.ArrayList;
import java.util.Base64;
import java.util.List;
import java.util.UUID;

/** The PKCS12 stores of {@link TestAuthority} as PEM files, written as cert-manager writes them. */
final class TestPem {

    /** {@code tls.crt}, {@code tls.key} and {@code ca.crt}. */
    record Trio(String certificate, String key, String authorities) {

        /** A Secret as cert-manager fills it by default: the traditional key format. */
        static Trio of(Path keys, Path trust) throws IOException {
            return new Trio(TestPem.certificate(keys), traditional(keys), TestPem.authorities(trust));
        }

        void write(Path dir) throws IOException {
            Files.writeString(dir.resolve("tls.crt"), certificate);
            Files.writeString(dir.resolve("tls.key"), key);
            Files.writeString(dir.resolve("ca.crt"), authorities);
        }

        /** Replaces the whole at once, as the kubelet does for a mounted Secret. */
        void mount(Path dir) throws IOException {
            Path version = Files.createDirectories(dir.resolve(".." + UUID.randomUUID()));
            write(version);
            Path next = Files.createSymbolicLink(dir.resolve("..data_tmp"), version.getFileName());
            Files.move(
                    next, dir.resolve("..data"), StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING);
            for (String name : List.of("tls.crt", "tls.key", "ca.crt")) {
                Path link = dir.resolve(name);
                if (!Files.exists(link)) Files.createSymbolicLink(link, Path.of("..data", name));
            }
        }
    }

    private TestPem() {}

    static TlsConfig.Builder config(Path dir) {
        return TlsConfig.builder().pem(dir.resolve("tls.crt"), dir.resolve("tls.key"), dir.resolve("ca.crt"));
    }

    /** The certificate and its intermediates; the self-signed root is left out. */
    static String certificate(Path keys) throws IOException {
        StringBuilder text = new StringBuilder();
        try {
            for (Certificate c : TestAuthority.load(keys).getCertificateChain("node")) {
                X509Certificate x = (X509Certificate) c;
                if (!x.getSubjectX500Principal().equals(x.getIssuerX500Principal())) {
                    text.append(block("CERTIFICATE", x.getEncoded()));
                }
            }
        } catch (GeneralSecurityException e) {
            throw new IOException(e);
        }
        return text.toString();
    }

    static String authorities(Path trust) throws IOException {
        StringBuilder text = new StringBuilder();
        try {
            KeyStore store = TestAuthority.load(trust);
            for (String alias : java.util.Collections.list(store.aliases())) {
                text.append(block("CERTIFICATE", store.getCertificate(alias).getEncoded()));
            }
        } catch (GeneralSecurityException e) {
            throw new IOException(e);
        }
        return text.toString();
    }

    static String pkcs8(Path keys) throws IOException {
        return block("PRIVATE KEY", key(keys).getEncoded());
    }

    /** PKCS#1 for RSA, SEC 1 with its curve for EC. */
    static String traditional(Path keys) throws IOException {
        PrivateKey key = key(keys);
        byte[] inner = value(elements(value(key.getEncoded())).get(2));
        if (!(key instanceof ECPrivateKey ec)) {
            return block("RSA PRIVATE KEY", inner);
        }
        byte[] algorithm = elements(value(key.getEncoded())).get(1);
        byte[] curve = elements(value(algorithm)).get(1);
        int size = (ec.getParams().getOrder().bitLength() + 7) / 8;
        byte[] secret = ec.getS().toByteArray();
        byte[] padded = new byte[size];
        int length = Math.min(size, secret.length);
        System.arraycopy(secret, secret.length - length, padded, size - length, length);
        return block("EC PRIVATE KEY", der(0x30, new byte[] {2, 1, 1}, der(0x04, padded), der(0xa0, curve)));
    }

    static String block(String type, byte[] der) {
        return "-----BEGIN " + type + "-----\n"
                + Base64.getMimeEncoder(64, new byte[] {'\n'}).encodeToString(der) + "\n-----END " + type + "-----\n";
    }

    private static PrivateKey key(Path keys) throws IOException {
        try {
            return (PrivateKey) TestAuthority.load(keys).getKey("node", TestCertificates.PASSWORD);
        } catch (GeneralSecurityException e) {
            throw new IOException(e);
        }
    }

    private static List<byte[]> elements(byte[] der) {
        List<byte[]> elements = new ArrayList<>();
        for (int at = 0; at < der.length; ) {
            int end = at + size(der, at);
            elements.add(java.util.Arrays.copyOfRange(der, at, end));
            at = end;
        }
        return elements;
    }

    private static byte[] value(byte[] element) {
        return java.util.Arrays.copyOfRange(element, element.length - content(element, 0), element.length);
    }

    private static int size(byte[] der, int at) {
        int first = der[at + 1] & 0xff;
        return 2 + (first < 0x80 ? 0 : first & 0x7f) + content(der, at);
    }

    private static int content(byte[] der, int at) {
        int first = der[at + 1] & 0xff;
        if (first < 0x80) return first;
        int value = 0;
        for (int i = 0; i < (first & 0x7f); i++) value = value << 8 | der[at + 2 + i] & 0xff;
        return value;
    }

    private static byte[] der(int tag, byte[]... parts) {
        ByteArrayOutputStream value = new ByteArrayOutputStream();
        for (byte[] part : parts) value.writeBytes(part);
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        out.write(tag);
        if (value.size() >= 0x80) out.write(0x81);
        out.write(value.size());
        out.writeBytes(value.toByteArray());
        return out.toByteArray();
    }
}

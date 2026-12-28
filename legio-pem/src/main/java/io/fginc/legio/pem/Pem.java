package io.fginc.legio.pem;

import io.fginc.legio.api.LegioException;
import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.security.GeneralSecurityException;
import java.security.KeyFactory;
import java.security.PrivateKey;
import java.security.PublicKey;
import java.security.cert.CertificateFactory;
import java.security.cert.X509Certificate;
import java.security.spec.PKCS8EncodedKeySpec;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Base64;
import java.util.List;

/**
 * Certificates and private keys in PEM text, as cert-manager and OpenSSL write them. Blocks of other types
 * and the text around blocks are ignored; a block cut short is an error. No exception carries content of a
 * key file, nor a cause that might.
 */
final class Pem {

    private static final String BEGIN = "-----BEGIN ";
    private static final String END = "-----END ";
    private static final String DASHES = "-----";

    private record Block(String type, byte[] der) {}

    private Pem() {}

    /** The certificates of a file, in its order; at least one. */
    static X509Certificate[] certificates(Path path, byte[] content) {
        List<X509Certificate> certificates = new ArrayList<>();
        for (Block block : blocks(path, content)) {
            if (!block.type().equals("CERTIFICATE")) continue;
            try {
                certificates.add((X509Certificate) CertificateFactory.getInstance("X.509")
                        .generateCertificate(new ByteArrayInputStream(block.der())));
            } catch (GeneralSecurityException e) {
                throw refused(path, "certificate " + (certificates.size() + 1) + " is not valid X.509");
            }
        }
        if (certificates.isEmpty()) {
            throw refused(path, "it holds no PEM certificate");
        }
        return certificates.toArray(X509Certificate[]::new);
    }

    /**
     * The only private key of a file, read as a key of the kind of {@code owner}, the public key of its
     * certificate: PKCS#8, or the older PKCS#1 (RSA) and SEC 1 (EC), which cert-manager writes by default.
     */
    static PrivateKey privateKey(Path path, byte[] content, PublicKey owner) {
        List<Block> keys = blocks(path, content).stream()
                .filter(b -> b.type().endsWith("PRIVATE KEY"))
                .toList();
        if (keys.size() != 1) {
            throw refused(path, "it must hold one PEM private key, not " + keys.size());
        }
        Block key = keys.getFirst();
        String algorithm = owner.getAlgorithm();
        byte[] pkcs8 = switch (key.type()) {
            case "PRIVATE KEY" -> key.der();
            case "RSA PRIVATE KEY", "EC PRIVATE KEY" -> pkcs8(owner, key.der());
            case "ENCRYPTED PRIVATE KEY" -> throw encrypted(path);
            default -> throw refused(path, "a " + key.type() + " is not supported, convert it to PKCS#8");
        };
        try {
            if (!key.type().equals("PRIVATE KEY") && !key.type().equals(algorithm + " PRIVATE KEY")) {
                throw new GeneralSecurityException();
            }
            return KeyFactory.getInstance(algorithm).generatePrivate(new PKCS8EncodedKeySpec(pkcs8));
        } catch (GeneralSecurityException | RuntimeException e) {
            throw refused(path, "it is not a private key for the " + algorithm + " key of the certificate");
        }
    }

    /**
     * Wraps a PKCS#1 or SEC 1 key as PKCS#8: version 0, the algorithm, the key. The algorithm, curve included,
     * is the first element of the encoded public key.
     */
    private static byte[] pkcs8(PublicKey owner, byte[] key) {
        byte[] spki = owner.getEncoded();
        int start = header(spki, 0);
        int end = header(spki, start) + length(spki, start);
        byte[] version = {2, 1, 0};
        return der(0x30, version, Arrays.copyOfRange(spki, start, end), der(0x04, key));
    }

    /** Where the value of the DER element at {@code at} begins. */
    private static int header(byte[] der, int at) {
        int first = der[at + 1] & 0xff;
        return at + 2 + (first < 0x80 ? 0 : first & 0x7f);
    }

    private static int length(byte[] der, int at) {
        int length = der[at + 1] & 0xff;
        if (length < 0x80) return length;
        int value = 0;
        for (int i = at + 2; i < header(der, at); i++) value = value << 8 | der[i] & 0xff;
        return value;
    }

    private static byte[] der(int tag, byte[]... parts) {
        ByteArrayOutputStream value = new ByteArrayOutputStream();
        for (byte[] part : parts) value.writeBytes(part);
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        out.write(tag);
        int size = value.size();
        if (size < 0x80) {
            out.write(size);
        } else {
            int bytes = (32 - Integer.numberOfLeadingZeros(size) + 7) / 8;
            out.write(0x80 | bytes);
            for (int i = bytes - 1; i >= 0; i--) out.write(size >>> 8 * i);
        }
        out.writeBytes(value.toByteArray());
        return out.toByteArray();
    }

    private static List<Block> blocks(Path path, byte[] content) {
        List<Block> blocks = new ArrayList<>();
        String type = null;
        StringBuilder text = new StringBuilder();
        for (String raw : new String(content, StandardCharsets.ISO_8859_1).split("\\R")) {
            String line = raw.strip();
            if (line.startsWith(BEGIN) && line.endsWith(DASHES) && type == null) {
                type = line.substring(BEGIN.length(), Math.max(BEGIN.length(), line.length() - DASHES.length()));
                text.setLength(0);
            } else if (type == null) {
                continue;
            } else if (line.equals(END + type + DASHES)) {
                try {
                    blocks.add(new Block(type, Base64.getDecoder().decode(text.toString())));
                } catch (IllegalArgumentException e) {
                    throw refused(path, "a PEM block is damaged");
                }
                type = null;
            } else if (line.startsWith("Proc-Type:") && line.endsWith("ENCRYPTED")) {
                throw encrypted(path);
            } else {
                text.append(line);
            }
        }
        if (type != null) {
            throw refused(path, "a PEM block is cut short");
        }
        return blocks;
    }

    private static LegioException encrypted(Path path) {
        return refused(path, "encrypted PEM keys are not supported: give a plain one, or a PKCS12 store");
    }

    private static LegioException refused(Path path, String reason) {
        return new LegioException("Cannot read the TLS file " + path + ": " + reason);
    }
}

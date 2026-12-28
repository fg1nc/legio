package io.fginc.legio.internal.net;

import java.nio.ByteBuffer;
import java.security.GeneralSecurityException;
import java.security.MessageDigest;
import javax.crypto.Mac;
import javax.crypto.SecretKey;

/**
 * HMAC-SHA256 of several byte strings, each prefixed with its length so that no two different
 * lists give the same input. Proves a node holds the cluster secret without sending it.
 */
public final class Hmac {

    /** Length of a tag, in bytes. */
    public static final int LENGTH = 32;

    private static final String ALGORITHM = "HmacSHA256";

    private Hmac() {}

    /** The tag of {@code parts} under {@code key}. */
    public static byte[] sign(SecretKey key, byte[]... parts) {
        try {
            Mac mac = Mac.getInstance(ALGORITHM);
            mac.init(key);
            for (byte[] part : parts) {
                mac.update(ByteBuffer.allocate(4).putInt(part.length).array());
                mac.update(part);
            }
            return mac.doFinal();
        } catch (GeneralSecurityException e) {
            throw new IllegalStateException("HmacSHA256 unavailable", e);
        }
    }

    /** Whether {@code tag} is the tag of {@code parts} under {@code key}; constant time. */
    public static boolean verify(SecretKey key, byte[] tag, byte[]... parts) {
        return MessageDigest.isEqual(sign(key, parts), tag);
    }
}

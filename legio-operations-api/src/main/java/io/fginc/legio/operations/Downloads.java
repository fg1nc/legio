package io.fginc.legio.operations;

import java.io.IOException;
import java.io.InputStream;
import java.nio.file.*;

/** Publish only a complete download. The caller owns the input stream. */
public final class Downloads {
    private Downloads() {}

    public static long copy(InputStream in, Path local, long expected) throws IOException {
        var target = local.toAbsolutePath();
        var staging = Files.createTempFile(target.getParent(), ".legio-", ".part");
        try {
            long copied = Files.copy(in, staging, StandardCopyOption.REPLACE_EXISTING);
            if (copied != expected)
                throw new IOException("Incomplete download: " + copied + " of " + expected + " bytes");
            try {
                Files.move(staging, target, StandardCopyOption.ATOMIC_MOVE);
            } catch (AtomicMoveNotSupportedException e) {
                Files.move(staging, target, StandardCopyOption.REPLACE_EXISTING);
            }
            return copied;
        } finally {
            Files.deleteIfExists(staging);
        }
    }
}

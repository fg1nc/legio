package io.fginc.legio.spi;

import java.io.IOException;

/**
 * A block a {@link BlockStore} holds no longer matches what was written: truncated, or its checksum
 * differs. The store has set the block aside; the caller treats it as missing and fetches another
 * copy.
 */
public final class CorruptBlockException extends IOException {

    private static final long serialVersionUID = 1L;

    /// Describes the corruption detected while accessing a stored block.
    ///
    /// @param message explanation of the failure
    public CorruptBlockException(String message) {
        super(message);
    }
}

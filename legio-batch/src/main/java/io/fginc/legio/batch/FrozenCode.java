package io.fginc.legio.batch;

import java.util.Objects;

/// JARs kept by [DurableBatches#freezeCode], named by their content. The same files give the same
/// reference on every member.
///
/// @param digest SHA-256 of the classes and resources, in hexadecimal
public record FrozenCode(String digest) {
    /// Rejects an absent digest.
    public FrozenCode {
        Objects.requireNonNull(digest, "digest");
    }
}

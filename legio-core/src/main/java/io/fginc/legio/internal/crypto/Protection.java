package io.fginc.legio.internal.crypto;

/** What {@link EncryptedMaps} hides of one map from the members that store it. */
public enum Protection {
    /** Keys and values stored as given. */
    NONE,
    /** Values sealed; keys stored as given, so the members see them. */
    VALUES,
    /** Values sealed; keys stored as their HMAC, the plain key sealed inside the value. */
    KEYS_AND_VALUES
}

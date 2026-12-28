package io.fginc.legio.server.spi;

/**
 * A caller recognized by a {@link SignIn}, for one request. Every right is refused by default, and an
 * exception refuses the right that was asked.
 */
public interface Access {

    /**
     * Who acts, for the audit: the server adds the name of the extension, as in {@code ldap:alice}.
     * From 1 to 200 characters, without control characters.
     */
    String name();

    /** Whether the caller administers the cluster, like the operator token: every right, on every map. */
    default boolean operator() {
        return false;
    }

    /** Whether the caller may read this map or structure, or also change it. Never asked for Legio's own maps. */
    default boolean map(String map, boolean write) {
        return false;
    }

    /** Whether the caller may follow this batch, or also pause, resume and cancel it. */
    default boolean batch(String id, boolean control) {
        return false;
    }
}

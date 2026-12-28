package io.fginc.legio;

/** How {@link LegioNode#restoreMaps} handles maps that the destination does not persist. */
public enum RestoreMode {
    /** Reject the entire backup before writing any entry if any map would only be held in memory. */
    REQUIRE_PERSISTENCE,

    /** Import all maps using the destination configuration. Volatile maps will not survive a full restart. */
    ALLOW_VOLATILE_MAPS
}

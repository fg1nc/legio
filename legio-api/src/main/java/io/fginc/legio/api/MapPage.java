package io.fginc.legio.api;

import java.util.List;
import java.util.Objects;

/**
 * One page of a map read with {@link LegioMap#page} or a native scan: at most the
 * number of items asked for, and where the next page starts.
 *
 * @param items the entries of the page, in the map's reading order (partition, then key bytes)
 * @param next  the cursor to pass for the next page; {@code null} after the last one. An opaque
 *              text made of URL-safe characters, valid for this map on any member of the same cluster
 *              as long as the number of partitions does not change
 */
public record MapPage<T>(List<T> items, String next) {

    /// Copies the items for this page and retains the continuation for the next request.
    ///
    /// @param items the entries of the page, in the map's reading order (partition, then key bytes)
    /// @param next the cursor to pass for the next page; `null` after the last one. An opaque text made of
    ///     URL-safe characters, valid for this map on any member of the same cluster as long as the number
    ///     of partitions does not change
    public MapPage {
        items = List.copyOf(Objects.requireNonNull(items, "items"));
    }

    /// {@return whether more entries may follow: {@link #next()} is set}
    public boolean hasNext() {
        return next != null;
    }
}

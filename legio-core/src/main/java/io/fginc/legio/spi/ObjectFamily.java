package io.fginc.legio.spi;

import java.util.List;
import java.util.Map;

/// The named objects of one type, as the module that keeps them knows them. A module returns its families from
/// [io.fginc.legio.MemberStructures#objects] or [io.fginc.legio.MemberConsensus#objects]: an object type needs
/// nothing else to be listed, measured and destroyed through [io.fginc.legio.api.Legio#objects].
public interface ObjectFamily {
    /// The type of the objects, in lower case with dashes, such as `ring-buffer`. Unique in the cluster, and never
    /// changed: applications and clients hold it.
    String type();

    /// The names of the objects that hold something, without order.
    Inventory inventory();

    /// @param complete false when a part of the cluster did not answer: names may be missing
    record Inventory(boolean complete, List<String> names) {
        public Inventory {
            names = List.copyOf(names);
        }
    }

    /// Measures of the whole object, whatever the member asked. Empty for a type whose members each hold a copy
    /// that they do not compare. A name without object gives zeros.
    default Map<String, Long> cluster(String name) {
        return Map.of();
    }

    /// Measures that only this member knows: its copy, or what it did since it started.
    default Map<String, Long> local(String name) {
        return Map.of();
    }

    /// Destroys the object of exactly this name. A copy that comes back later must not bring it back, and doing it
    /// again must be harmless.
    ///
    /// @return whether something was destroyed
    /// @throws IllegalStateException when the object is in use and its type refuses that; nothing changed
    boolean destroy(String name);
}

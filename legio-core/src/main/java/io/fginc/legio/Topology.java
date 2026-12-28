package io.fginc.legio;

import java.io.Serializable;
import java.util.Objects;

/**
 * Where a member runs, for the placement of partition copies: its zone (a data center or cloud
 * availability zone), optionally its rack inside the zone, and its host (the machine, or the
 * Kubernetes node). The copies of a partition go to distinct hosts first, then distinct racks and
 * zones, as far as the members allow: losing a host, a rack or a whole zone then loses at most one
 * copy of each partition when there are enough of them.
 *
 * <p>Each level is a free name; an empty string means undeclared. Levels nest: two members share a
 * rack only if they share the zone, and a host only if they share the rack. A member that declares
 * no host is taken as alone on its own host. Names are at most {@value #MAX_LENGTH} characters,
 * without control characters.
 *
 * <p>Set with {@link LegioConfig.Builder#topology(Topology)} or the variables {@code LEGIO_ZONE},
 * {@code LEGIO_RACK} and {@code LEGIO_HOST}. Placement uses the topology only when every data member
 * declares one: see {@link PlacementInfo}.
 *
 * @param zone zone of the member, {@code ""} when undeclared
 * @param rack rack inside the zone, {@code ""} when undeclared
 * @param host machine of the member, {@code ""} when undeclared
 */
public record Topology(String zone, String rack, String host) implements Serializable {

    /** Longest name of a level, in characters. */
    public static final int MAX_LENGTH = 253;

    /** Nothing declared: the default. */
    public static final Topology NONE = new Topology("", "", "");

    /// Declares the placement of one member. Use an empty string for each unknown level.
    ///
    /// @param zone zone of the member, `""` when undeclared
    /// @param rack rack inside the zone, `""` when undeclared
    /// @param host machine of the member, `""` when undeclared
    public Topology {
        check("zone", zone);
        check("rack", rack);
        check("host", host);
    }

    /// A member in `zone`, on `host`, without rack.
    ///
    /// @param zone failure zone containing the host
    /// @param host physical host identifier
    /// @return the placement without a rack declaration
    public static Topology of(String zone, String host) {
        return new Topology(zone, "", host);
    }

    /// {@return whether at least one level is declared}
    public boolean declared() {
        return !zone.isEmpty() || !rack.isEmpty() || !host.isEmpty();
    }

    /// Returns a copy with the new zone and the same rack and host.
    ///
    /// @param zone failure zone containing the host
    /// @return a copy preserving the host and rack
    public Topology withZone(String zone) {
        return new Topology(zone, rack, host);
    }

    /// Returns a copy with the new rack and the same zone and host.
    ///
    /// @param rack rack identifier within the zone
    /// @return a copy preserving the host and zone
    public Topology withRack(String rack) {
        return new Topology(zone, rack, host);
    }

    /// Returns a copy with the new host and the same zone and rack.
    ///
    /// @param host physical host identifier
    /// @return a copy preserving the zone and rack
    public Topology withHost(String host) {
        return new Topology(zone, rack, host);
    }

    /// `zone/rack/host`, undeclared levels as `-`; `-` when nothing is declared.
    ///
    /// @return the placement formatted for a member report
    @Override
    public String toString() {
        if (!declared()) {
            return "-";
        }
        return (zone.isEmpty() ? "-" : zone) + "/" + (rack.isEmpty() ? "-" : rack) + "/"
                + (host.isEmpty() ? "-" : host);
    }

    private static void check(String level, String name) {
        Objects.requireNonNull(name, level);
        if (name.length() > MAX_LENGTH) {
            throw new IllegalArgumentException("Topology " + level + " is longer than " + MAX_LENGTH + " characters");
        }
        if (name.chars().anyMatch(Character::isISOControl)) {
            throw new IllegalArgumentException("Topology " + level + " contains a control character: " + name);
        }
        if (!name.equals(name.strip())) {
            throw new IllegalArgumentException("Topology " + level + " has leading or trailing spaces: '" + name + "'");
        }
    }
}

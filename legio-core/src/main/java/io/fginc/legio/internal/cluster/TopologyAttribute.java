package io.fginc.legio.internal.cluster;

import io.fginc.legio.Topology;
import java.util.Collections;
import java.util.Map;
import java.util.Optional;
import java.util.TreeMap;

/**
 * The reserved member attribute that carries a member's {@link Topology}: published once by the
 * member at start when its configuration declares one, gossiped with its {@link MemberRecord}.
 * It counts in {@link MemberRecord#MAX_ATTRIBUTES}, so a member of the previous version, which reads
 * it as an ordinary attribute, accepts the record.
 *
 * <p>Value: zone, rack and host joined by the unit separator {@code U+001F}, which {@link Topology}
 * forbids in names.
 */
public final class TopologyAttribute {

    /** Key of the attribute; applications cannot publish it. */
    public static final String KEY = "legio.topology";

    private static final char SEPARATOR = '\u001F';

    private TopologyAttribute() {}

    static String encode(Topology topology) {
        return topology.zone() + SEPARATOR + topology.rack() + SEPARATOR + topology.host();
    }

    /** The topology a record publishes; empty when it publishes none, or a value this version cannot read. */
    public static Optional<Topology> of(MemberRecord record) {
        return decode(record.attributes().get(KEY));
    }

    static Optional<Topology> decode(String value) {
        if (value == null) {
            return Optional.empty();
        }
        String[] levels = value.split(String.valueOf(SEPARATOR), -1);
        if (levels.length != 3) {
            return Optional.empty();
        }
        try {
            Topology topology = new Topology(levels[0], levels[1], levels[2]);
            return topology.declared() ? Optional.of(topology) : Optional.empty();
        } catch (IllegalArgumentException malformed) {
            return Optional.empty();
        }
    }

    /** {@code attributes} without the reserved ones: what the application published. */
    public static Map<String, String> visible(Map<String, String> attributes) {
        if (!attributes.containsKey(KEY)
                && !attributes.containsKey(MemberRecord.SERVICES)
                && !attributes.containsKey(MemberRecord.POLICY)
                && !attributes.containsKey(PersistenceAttribute.KEY)
                && !attributes.containsKey(PersistenceAttribute.ACCEPT_KEY)
                && !attributes.containsKey(CpAttribute.KEY)
                && !attributes.containsKey(Majority.KEY)
                && !attributes.containsKey(EntryAttribute.KEY)) {
            return attributes;
        }
        Map<String, String> visible = new TreeMap<>(attributes);
        visible.remove(KEY);
        visible.remove(MemberRecord.SERVICES);
        visible.remove(MemberRecord.POLICY);
        visible.remove(PersistenceAttribute.KEY);
        visible.remove(PersistenceAttribute.ACCEPT_KEY);
        visible.remove(CpAttribute.KEY);
        visible.remove(Majority.KEY);
        visible.remove(EntryAttribute.KEY);
        return Collections.unmodifiableMap(visible);
    }
}

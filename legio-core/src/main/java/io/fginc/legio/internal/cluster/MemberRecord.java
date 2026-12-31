package io.fginc.legio.internal.cluster;

import io.fginc.legio.Member;
import io.fginc.legio.internal.net.Wire;
import io.fginc.legio.spi.BoundedInput;
import java.io.DataInput;
import java.io.DataOutput;
import java.io.IOException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.TreeMap;

/**
 * What a node knows about one member: the process it runs, its incarnation, its state and the
 * attributes it publishes.
 *
 * <p>The {@code generation} names the member's process: its start time ({@code Clock.millis()}), so a
 * member that restarts with the same uuid (stable identity) comes back with a higher generation. A
 * member that hears of a higher generation of itself (its clock went back across a restart) takes
 * that one plus one. The incarnation only grows within a generation, and only the member itself
 * raises it: to contradict a suspicion or a death notice about it, or to publish new attributes. The
 * attributes travel with the incarnation that published them, so the newest set wins everywhere by
 * the same rule as the state; a restarted process starts without attributes.
 *
 * @param attributes small public key-value pairs the member publishes about itself (see
 *                   {@link #MAX_ATTRIBUTES}); sorted by key
 */
public record MemberRecord(
        Member member, long generation, long incarnation, MemberState state, Map<String, String> attributes) {

    /** Reserved attribute carrying the cluster state as {@code revision:STATE}; not counted in {@link #MAX_ATTRIBUTES}. */
    static final String POLICY = "legio.cluster.policy";

    /** Published by the local maintenance controller only. Presence excludes a member from placement. */
    public static final String MAINTENANCE = "legio.maintenance";

    /** Exact protocols ready on this process. Absent when none are enabled. */
    public static final String SERVICES = "legio.services";

    /** Most attributes a member may publish. */
    public static final int MAX_ATTRIBUTES = 32;

    /** Longest attribute key, in characters. */
    public static final int MAX_KEY_LENGTH = 128;

    /** Longest attribute value, in characters. */
    public static final int MAX_VALUE_LENGTH = 1024;

    public MemberRecord {
        Objects.requireNonNull(member, "member");
        Objects.requireNonNull(state, "state");
        attributes.forEach((k, v) -> Objects.requireNonNull(v, k));
        attributes = Collections.unmodifiableMap(new TreeMap<>(attributes));
    }

    /** A record without attributes. */
    public MemberRecord(Member member, long generation, long incarnation, MemberState state) {
        this(member, generation, incarnation, state, Map.of());
    }

    /** A record of generation 0, without attributes. */
    public MemberRecord(Member member, long incarnation, MemberState state) {
        this(member, 0, incarnation, state);
    }

    public String uuid() {
        return member.uuid();
    }

    public MemberRecord with(MemberState newState) {
        return new MemberRecord(member, generation, incarnation, newState, attributes);
    }

    /**
     * Checks one attribute against the limits of {@link #MAX_KEY_LENGTH} and
     * {@link #MAX_VALUE_LENGTH}; a null value stands for a removal.
     *
     * @throws IllegalArgumentException when the key is blank or a limit is exceeded
     */
    public static void checkAttribute(String key, String value) {
        Objects.requireNonNull(key, "key");
        if (key.isBlank() || key.length() > MAX_KEY_LENGTH) {
            throw new IllegalArgumentException("Attribute key must be 1 to " + MAX_KEY_LENGTH + " characters: " + key);
        }
        if (value != null && value.length() > MAX_VALUE_LENGTH) {
            throw new IllegalArgumentException(
                    "Attribute " + key + " is longer than " + MAX_VALUE_LENGTH + " characters");
        }
    }

    /** The most entries {@code attributes} may have: the reserved ones that do not count come on top. */
    static int allowed(Map<String, String> attributes) {
        return MAX_ATTRIBUTES
                + (attributes.containsKey(POLICY) ? 1 : 0)
                + (attributes.containsKey(Majority.KEY) ? 1 : 0)
                + (attributes.containsKey(EntryAttribute.KEY) ? 1 : 0);
    }

    /** True when this record is about a later process of the same member: it restarted. */
    public boolean isRestartOf(MemberRecord earlier) {
        return generation > earlier.generation;
    }

    /**
     * True when a node holding {@code current} must replace it with this record: a higher
     * generation wins, then a higher incarnation, then, at equal incarnation, the worse state.
     * Within a generation, {@link MemberState#LEFT} is never replaced. These rules form a total
     * order, so every node ends with the same record whatever order it hears them in.
     */
    public boolean supersedes(MemberRecord current) {
        if (generation != current.generation) {
            return generation > current.generation;
        }
        if (current.state == MemberState.LEFT) {
            return false;
        }
        if (incarnation != current.incarnation) {
            return incarnation > current.incarnation;
        }
        return state.compareTo(current.state) > 0;
    }

    static void writeAll(DataOutput out, List<MemberRecord> records) throws IOException {
        out.writeInt(records.size());
        for (MemberRecord r : records) {
            write(out, r);
        }
    }

    static List<MemberRecord> readAll(DataInput in) throws IOException {
        int n = BoundedInput.count(in, 1);
        List<MemberRecord> records = new ArrayList<>(n);
        for (int i = 0; i < n; i++) {
            records.add(read(in));
        }
        return List.copyOf(records);
    }

    static void write(DataOutput out, MemberRecord r) throws IOException {
        Wire.writeMember(out, r.member);
        out.writeLong(r.generation);
        out.writeLong(r.incarnation);
        out.writeByte(r.state.ordinal());
        out.writeShort(r.attributes.size());
        for (Map.Entry<String, String> a : r.attributes.entrySet()) {
            out.writeUTF(a.getKey());
            out.writeUTF(a.getValue());
        }
    }

    static MemberRecord read(DataInput in) throws IOException {
        Member member = Wire.readMember(in);
        long generation = in.readLong();
        long incarnation = in.readLong();
        int state = in.readByte();
        int count = in.readUnsignedShort();
        if (member == null || state < 0 || state >= MemberState.values().length || count > MAX_ATTRIBUTES + 2) {
            throw new IOException("malformed member record");
        }
        Map<String, String> attributes = new TreeMap<>();
        for (int i = 0; i < count; i++) {
            attributes.put(in.readUTF(), in.readUTF());
        }
        if (count > allowed(attributes)) throw new IOException("too many attributes");
        return new MemberRecord(member, generation, incarnation, MemberState.values()[state], attributes);
    }
}

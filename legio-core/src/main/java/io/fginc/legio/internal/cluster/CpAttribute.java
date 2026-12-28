package io.fginc.legio.internal.cluster;

import java.util.Optional;

/**
 * The reserved member attribute of the CP subsystem, gossiped with the {@link MemberRecord}: the
 * Raft identity of a data member and where it stands in the formation of the CP groups. It counts
 * in {@link MemberRecord#MAX_ATTRIBUTES}, so a member of the previous version reads it as an
 * ordinary attribute.
 *
 * <p>Value: {@code <raft id>;<boot>}. The Raft id names the member's Raft storage: kept across
 * restarts when the member persists, new at each start otherwise. {@code boot} is empty, or
 * {@code p:<id>} (the member proposes the initial CP members named by {@code id}), {@code b:<id>}
 * (it formed the groups with them) or {@code a:<id>} (it joined groups formed by others).
 *
 * @param raftId the member's Raft id
 * @param boot   where it stands in the formation of the CP groups; empty when nowhere
 */
public record CpAttribute(String raftId, String boot) {

    /** Key of the attribute; applications cannot publish it. */
    public static final String KEY = "legio.cp";

    /** The attribute's value. */
    public String encode() {
        return raftId + ";" + boot;
    }

    /** What {@code record} publishes; empty when it publishes nothing, or a value this version cannot read. */
    public static Optional<CpAttribute> of(MemberRecord record) {
        String value = record.attributes().get(KEY);
        if (value == null) {
            return Optional.empty();
        }
        int separator = value.indexOf(';');
        if (separator <= 0) {
            return Optional.empty();
        }
        return Optional.of(new CpAttribute(value.substring(0, separator), value.substring(separator + 1)));
    }
}

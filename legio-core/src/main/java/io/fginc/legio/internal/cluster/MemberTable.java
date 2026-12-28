package io.fginc.legio.internal.cluster;

import io.fginc.legio.Member;
import io.fginc.legio.spi.Address;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;

/**
 * This node's member list: one {@link MemberRecord} per known member, this node included, with the
 * time it last changed. Pure state and SWIM's merge rules: no network, no clock read, no lock (the
 * owner serializes calls). Members that are dead or left stay as tombstones until {@link #purge},
 * so that an old record cannot bring them back. A purged tombstone is then remembered, out of the
 * list, for one more retention: the other members purge theirs at about the same time, and until
 * they do, the copy they gossip must not come back here as a new tombstone, kept a whole retention
 * again, and passed back to them in turn.
 */
final class MemberTable {

    private record Entry(MemberRecord record, long since) {}

    private final String selfUuid;
    private final Address selfAddress;
    private final Map<String, Entry> entries = new LinkedHashMap<>();
    private final Map<String, Entry> forgotten = new HashMap<>();

    /** @param generation this node's process: its start time, see {@link MemberRecord#generation()} */
    MemberTable(Member self, long generation, long now) {
        this.selfUuid = self.uuid();
        this.selfAddress = self.address();
        entries.put(selfUuid, new Entry(new MemberRecord(self, generation, 0, MemberState.ALIVE), now));
    }

    MemberRecord self() {
        return entries.get(selfUuid).record();
    }

    Optional<MemberRecord> get(String uuid) {
        Entry e = entries.get(uuid);
        return e == null ? Optional.empty() : Optional.of(e.record());
    }

    /**
     * Merges a record heard from another node; returns the record that changed here, if any.
     *
     * <p>Besides the order of {@link MemberRecord#supersedes}:
     * <ul>
     *   <li>A record about this node that suspects it or declares it dead is refuted: this node takes
     *       a higher incarnation, and the returned record is that refutation, to be spread.</li>
     *   <li>A record about this node with a higher generation (an earlier process of this member
     *       started later by its clock) makes this node take that generation plus one.</li>
     *   <li>A death notice about a member this node counts only makes it a suspect here: only this
     *       node's own suspicion timeout declares a member dead, so the member always gets a whole
     *       timeout to refute. This matters after a network cut, when each side brings death notices
     *       about members the other side can reach.</li>
     *   <li>A record at the largest generation or incarnation ({@code Long.MAX_VALUE}) is ignored: no
     *       process reaches it, and nothing could supersede or refute it.</li>
     *   <li>Another uuid at this node's own address is an earlier process of this address: dead.</li>
     *   <li>A dead or left record about an unknown member is kept as a tombstone but reported as no
     *       change.</li>
     *   <li>A dead or left record about a member whose tombstone was purged less than a retention
     *       ago is ignored unless it supersedes that tombstone. A counted record is merged as about
     *       any unknown member: a member cut off while the others declared it dead never heard of
     *       its death, so it cannot refute it, and must still be able to come back.</li>
     * </ul>
     */
    Optional<MemberRecord> merge(MemberRecord heard, long now) {
        if (heard.generation() == Long.MAX_VALUE || heard.incarnation() == Long.MAX_VALUE) {
            // No process reaches these values (a start time in milliseconds, a count of refutations),
            // and a record there could never be superseded nor refuted: corrupt or hostile, ignored.
            return Optional.empty();
        }
        if (heard.uuid().equals(selfUuid)) {
            MemberRecord self = self();
            if (self.state() != MemberState.ALIVE) {
                return Optional.empty();
            }
            if (heard.generation() > self.generation()) {
                return Optional.of(put(
                        new MemberRecord(
                                self.member(), heard.generation() + 1, 0, MemberState.ALIVE, self.attributes()),
                        now));
            }
            boolean accused = heard.state() == MemberState.SUSPECT || heard.state() == MemberState.DEAD;
            if (accused && heard.generation() == self.generation() && heard.incarnation() >= self.incarnation()) {
                return Optional.of(put(
                        new MemberRecord(
                                self.member(),
                                self.generation(),
                                heard.incarnation() + 1,
                                MemberState.ALIVE,
                                self.attributes()),
                        now));
            }
            return Optional.empty();
        }
        if (heard.state().counted() && heard.member().address().equals(selfAddress)) {
            heard = heard.with(MemberState.DEAD);
        }
        Entry current = entries.get(heard.uuid());
        if (current == null) {
            Entry purged = forgotten.get(heard.uuid());
            if (purged != null && !heard.state().counted() && !heard.supersedes(purged.record())) {
                return Optional.empty();
            }
            forgotten.remove(heard.uuid());
            entries.put(heard.uuid(), new Entry(heard, now));
            return heard.state().counted() ? Optional.of(heard) : Optional.empty();
        }
        if (!heard.supersedes(current.record())) {
            return Optional.empty();
        }
        MemberRecord known = current.record();
        if (heard.state() == MemberState.DEAD && known.state().counted()) {
            boolean alreadySuspect = known.state() == MemberState.SUSPECT
                    && known.generation() == heard.generation()
                    && known.incarnation() == heard.incarnation();
            return alreadySuspect ? Optional.empty() : Optional.of(put(heard.with(MemberState.SUSPECT), now));
        }
        return Optional.of(put(heard, now));
    }

    /**
     * Applies a record heard from the member itself (the sender of a message): its process runs at
     * its address now, so any other uuid counted at that address is an earlier process, dead.
     * Returns the records that changed.
     */
    List<MemberRecord> claimAddress(MemberRecord firstHand, long now) {
        List<MemberRecord> changed = new ArrayList<>();
        if (!firstHand.state().counted()) {
            return changed;
        }
        Address address = firstHand.member().address();
        for (Entry e : List.copyOf(entries.values())) {
            MemberRecord r = e.record();
            if (r.state().counted()
                    && !r.uuid().equals(firstHand.uuid())
                    && !r.uuid().equals(selfUuid)
                    && r.member().address().equals(address)) {
                changed.add(put(r.with(MemberState.DEAD), now));
            }
        }
        return changed;
    }

    /**
     * True when {@code heard} is about a later process of a member this node counts: the member
     * restarted with the same identity, and what its earlier process held or ran is gone.
     */
    boolean isRestart(MemberRecord heard) {
        Entry current = entries.get(heard.uuid());
        return current != null
                && !heard.uuid().equals(selfUuid)
                && current.record().state().counted()
                && heard.isRestartOf(current.record());
    }

    /**
     * Publishes new attributes for this node: its record takes a higher incarnation, so that the
     * new set supersedes the old one on every member. Returns the record to spread, or empty when
     * the attributes are unchanged or this node has left.
     */
    Optional<MemberRecord> publish(Map<String, String> attributes, long now) {
        MemberRecord self = self();
        if (self.state() != MemberState.ALIVE || self.attributes().equals(attributes)) {
            return Optional.empty();
        }
        return Optional.of(put(
                new MemberRecord(
                        self.member(),
                        self.generation(),
                        Math.addExact(self.incarnation(), 1),
                        MemberState.ALIVE,
                        attributes),
                now));
    }

    /** Records a decision of this node (suspicion, death, its own departure). */
    MemberRecord put(MemberRecord record, long now) {
        entries.put(record.uuid(), new Entry(record, now));
        return record;
    }

    /** Every record, tombstones and this node included: the state a push-pull exchange sends. */
    List<MemberRecord> all() {
        return entries.values().stream().map(Entry::record).toList();
    }

    /** Members in {@code state}, this node excluded, in the order they were first heard of. */
    List<MemberRecord> others(MemberState state) {
        return entries.values().stream()
                .map(Entry::record)
                .filter(r -> r.state() == state && !r.uuid().equals(selfUuid))
                .toList();
    }

    /** The members a view counts, this node included while it has not left. */
    ClusterView view() {
        List<Member> members = new ArrayList<>();
        var maintenance = new java.util.HashSet<String>();
        for (Entry entry : entries.values()) {
            MemberRecord record = entry.record();
            if (!record.state().counted()) continue;
            members.add(record.member());
            if (record.attributes().containsKey(MemberRecord.MAINTENANCE)) maintenance.add(record.uuid());
        }
        return new ClusterView(members, maintenance);
    }

    /** Suspects whose record has not changed for {@code timeout} nanoseconds. */
    List<MemberRecord> suspectsOlderThan(long now, long timeout) {
        List<MemberRecord> expired = new ArrayList<>();
        for (Entry e : entries.values()) {
            if (e.record().state() == MemberState.SUSPECT && now - e.since() >= timeout) {
                expired.add(e.record());
            }
        }
        return expired;
    }

    /**
     * Forgets tombstones older than {@code retention} nanoseconds. A forgotten tombstone still
     * stops the tombstones it supersedes for one more {@code retention}, see {@link #merge}.
     */
    void purge(long now, long retention) {
        forgotten.values().removeIf(e -> now - e.since() >= retention);
        entries.values().removeIf(e -> {
            boolean old = !e.record().state().counted()
                    && !e.record().uuid().equals(selfUuid)
                    && now - e.since() >= retention;
            if (old) {
                forgotten.put(e.record().uuid(), new Entry(e.record(), now));
            }
            return old;
        });
    }

    int counted() {
        return (int) entries.values().stream()
                .filter(e -> e.record().state().counted())
                .count();
    }
}

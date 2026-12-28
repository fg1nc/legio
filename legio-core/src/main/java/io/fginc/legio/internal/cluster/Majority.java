package io.fginc.legio.internal.cluster;

import io.fginc.legio.Member;
import java.util.Collection;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;
import java.util.function.BooleanSupplier;
import java.util.function.Consumer;
import java.util.function.Predicate;
import java.util.function.Supplier;
import java.util.regex.Pattern;
import java.util.stream.Collectors;

/**
 * Tells whether this node is on the one side of a network cut that may go on alone. Work that must not
 * run on both sides asks {@link #verdict()} first; nothing else in the cluster depends on it.
 *
 * <p>The members agree on a <b>reference</b>: the processes of the data members the cluster counts on.
 * A side goes on while it sees <b>more than half</b> of them. Members in maintenance count, lite
 * members do not. A suspected member is no longer enough to start or publish anything, but only its
 * declared death suspends: a pause of a member or a lost message does not stop work.
 *
 * <ul>
 *   <li><b>Certain departures.</b> A process that left cleanly, was restarted, or was replaced by
 *       another one at its address no longer runs: it leaves the count at once. A process declared
 *       dead may only be out of reach: it stays in the count.</li>
 *   <li><b>Changes.</b> On a side that may go on, the smallest member proposes the data members it sees
 *       as the next reference: newcomers enter, dead members leave. Until more than half of the
 *       previous reference has published the proposal, a side needs more than half of both. A member
 *       supports one proposal per version. Any side that could still rely on the previous reference
 *       then holds a member that knows the next one.</li>
 *   <li><b>First reference.</b> A process that knows none founds one with itself alone, then takes the
 *       reference of the cluster it meets.</li>
 * </ul>
 *
 * <p>The reference is a gossiped attribute, lost with the processes that hold it. Between a cut and the
 * first suspicions, both sides still see everyone. Safe for concurrent use; must
 * not be called from a {@link MembershipListener}.
 */
public final class Majority {

    /** Reserved attribute carrying the reference; not counted in {@link MemberRecord#MAX_ATTRIBUTES}. */
    static final String KEY = "legio.cluster.reference";

    /** What this node may do. */
    public enum Side {
        /** This side sees more than half of the reference. */
        ALLOWED,
        /**
         * Not known yet: too many members are suspected, two proposals compete, or no reference was heard.
         * Start and publish nothing, stop nothing.
         */
        SETTLING,
        /** This side sees half of the reference or less: the other one may be going on. */
        SUSPENDED
    }

    /**
     * The side this node is on.
     *
     * @param reason  explains {@link Side#SUSPENDED}, else {@code null}
     * @param settled whether every data member seen is in the reference and publishes it: any minority of them
     *                can then be lost without suspending the others
     */
    public record Verdict(Side side, String reason, boolean settled) {
        Verdict(Side side, String reason) {
            this(side, reason, false);
        }
    }

    /**
     * @param members  the processes counted, as {@link #process} names them
     * @param previous while the reference is only proposed, the one it replaces; empty once it serves
     */
    record Reference(long version, boolean agreed, Set<String> members, Set<String> previous) {

        /** The latest version, then the one agreed on, then an arbitrary order every member shares. */
        private static final Comparator<Reference> ORDER = Comparator.comparingLong(Reference::version)
                .thenComparing(Reference::agreed)
                .thenComparing(Reference::encode);

        /** The names {@link #process} gives, at least one. */
        private static final Pattern PROCESSES =
                Pattern.compile("[0-9a-z]{1,13}\\.-?[0-9a-z]{1,12}(,[0-9a-z]{1,13}\\.-?[0-9a-z]{1,12})*+");

        Reference {
            members = new TreeSet<>(members);
            previous = new TreeSet<>(previous);
        }

        String encode() {
            return version + ":" + (agreed ? "" : String.join(",", previous)) + ":" + String.join(",", members);
        }

        /** The reference {@code value} carries; {@code null} when absent or unreadable. */
        static Reference decode(String value) {
            if (value == null) return null;
            String[] parts = value.split(":", -1);
            if (parts.length != 3 || !PROCESSES.matcher(parts[2]).matches()) return null;
            if (!parts[1].isEmpty() && !PROCESSES.matcher(parts[1]).matches()) return null;
            try {
                long version = Long.parseLong(parts[0]);
                Set<String> previous = parts[1].isEmpty() ? Set.of() : Set.of(parts[1].split(","));
                if (version < 1 || version == Long.MAX_VALUE) return null;
                return new Reference(version, previous.isEmpty(), Set.of(parts[2].split(",")), previous);
            } catch (IllegalArgumentException malformed) {
                return null;
            }
        }
    }

    private final Member self;
    private final BooleanSupplier joined;
    private final Supplier<List<MemberRecord>> records;
    private final Consumer<String> publisher;
    // Guarded by this.
    private Reference reference;
    private volatile Verdict verdict = new Verdict(Side.SETTLING, null);
    /** The member behind each counted process this node has seen. */
    private final Map<String, Member> known = new HashMap<>();
    /** The counted processes that certainly stopped: their tombstones are forgotten before the reference changes. */
    private final Set<String> gone = new HashSet<>();

    public Majority(SwimMembership membership) {
        this(membership.self(), membership::joined, membership::records, membership::setReference);
    }

    /** @param publisher sets this member's {@link #KEY} attribute */
    Majority(Member self, BooleanSupplier joined, Supplier<List<MemberRecord>> records, Consumer<String> publisher) {
        this.self = self;
        this.joined = joined;
        this.records = records;
        this.publisher = publisher;
    }

    /** Looks at the members again; a data member then publishes the reference it holds. Run it several times a second. */
    public synchronized Verdict verdict() {
        if (!joined.getAsBoolean()) return verdict;
        Sight sight = new Sight(records.get());
        Reference before = reference;
        for (Reference next = next(sight); next != null; next = next(sight)) reference = next;
        if (reference != null && !reference.equals(before) && !self.lite()) {
            publisher.accept(reference.encode());
        }
        verdict = judge(sight);
        return verdict;
    }

    /** The last {@link #verdict()} of a data member, which looks at a steady pace; a lite member looks now. */
    public Verdict current() {
        return self.lite() ? verdict() : verdict;
    }

    /** What this node sees of the members, by the names the reference gives them. */
    private final class Sight {
        final Map<String, MemberRecord> data = new HashMap<>();
        /** The processes of the data members counted now. */
        final Map<String, MemberRecord> running = new HashMap<>();
        /** The references the members publish, this node's own excluded; by process. */
        final Map<String, Reference> published = new HashMap<>();

        Sight(List<MemberRecord> records) {
            Map<Object, String> addresses = new HashMap<>();
            for (MemberRecord record : records) {
                if (record.state().counted()) addresses.put(record.member().address(), record.uuid());
            }
            for (MemberRecord record : records) {
                if (record.member().lite()) continue;
                String process = process(record);
                data.put(name(record.uuid()), record);
                if (record.state().counted()) running.put(process, record);
                Reference heard = Reference.decode(record.attributes().get(KEY));
                if (heard != null && !record.uuid().equals(self.uuid())) published.put(process, heard);
                known.put(process, record.member());
            }
            known.forEach((process, member) -> {
                MemberRecord record = data.get(process.substring(0, process.indexOf('.')));
                String at = addresses.get(member.address());
                if (at != null && !at.equals(member.uuid()) && !running.containsKey(process)
                        || record != null
                                && record.state() == MemberState.LEFT
                                && process(record).equals(process)) {
                    gone.add(process);
                }
            });
        }

        boolean stopped(String process) {
            if (gone.contains(process)) return true;
            int dot = process.indexOf('.');
            MemberRecord record = data.get(process.substring(0, dot));
            return record != null && record.generation() > Long.parseLong(process.substring(dot + 1), 36);
        }

        /** The processes of {@code reference} that may still run. */
        Set<String> live(Collection<String> reference) {
            return reference.stream().filter(p -> !stopped(p)).collect(Collectors.toSet());
        }

        /** Whether more than half of the processes of {@code reference} that may still run satisfy {@code test}. */
        boolean most(Collection<String> reference, Predicate<String> test) {
            Set<String> live = live(reference);
            return live.stream().filter(test).count() * 2 > live.size();
        }

        Reference held(String process) {
            return process.equals(self()) ? reference : published.get(process);
        }

        /** Whether {@code process} is counted, without any suspicion. */
        boolean alive(String process) {
            return running.containsKey(process) && running.get(process).state() == MemberState.ALIVE;
        }

        String self() {
            return data.get(name(self.uuid())) instanceof MemberRecord own ? process(own) : "";
        }
    }

    /** The reference this node must hold instead of the current one, or {@code null}. Caller holds the lock. */
    private Reference next(Sight sight) {
        Reference best = sight.published.values().stream().max(Reference.ORDER).orElse(null);
        // One vote per version: between two proposals the first one stays, an agreed one replaces it.
        if (best != null
                && (reference == null
                        || best.version() > reference.version()
                        || best.version() == reference.version()
                                && best.agreed()
                                && Reference.ORDER.compare(best, reference) > 0)) return best;
        boolean lite = self.lite();
        if (reference == null) return lite ? null : new Reference(1, true, Set.of(sight.self()), Set.of());
        if (!reference.agreed()) {
            Set<String> voters = sight.live(reference.previous());
            if (voters.isEmpty()
                    || sight.most(voters, p -> sight.running.containsKey(p) && reference.equals(sight.held(p)))) {
                return new Reference(reference.version(), true, reference.members(), Set.of());
            }
            // Every vote is known and none won: all the members make the same choice.
            if (best != null && split(sight) && sight.running.keySet().containsAll(voters)) {
                Reference chosen =
                        voters.stream().map(sight::held).max(Reference.ORDER).orElseThrow();
                return lite || chosen.equals(reference) ? null : chosen;
            }
            return null;
        }
        if (lite || !sight.running.containsKey(sight.self())) return null;
        Set<String> members = sight.live(reference.members());
        Set<String> proposers = members.isEmpty()
                ? sight.running.keySet()
                : members.stream().filter(sight.running::containsKey).collect(Collectors.toSet());
        String first = proposers.stream()
                .min(Comparator.comparing(p -> sight.running.get(p).uuid()))
                .orElse(null);
        if (!sight.self().equals(first)
                || !members.isEmpty() && !sight.most(members, sight::alive)
                || sight.running.keySet().equals(reference.members())) return null;
        return new Reference(reference.version() + 1, false, sight.running.keySet(), reference.members());
    }

    /** Whether every member that votes and is seen has voted, without a winner. Caller holds the lock. */
    private boolean split(Sight sight) {
        List<Reference> votes = sight.live(reference.previous()).stream()
                .filter(sight.running::containsKey)
                .map(sight::held)
                .toList();
        return votes.stream().allMatch(v -> v != null && v.version() == reference.version() && !v.agreed())
                && votes.stream().distinct().count() > 1;
    }

    /** Caller holds the lock. */
    private Verdict judge(Sight sight) {
        if (reference == null) return new Verdict(Side.SETTLING, null);
        known.keySet().removeIf(p -> !counts(p) && !sight.running.containsKey(p));
        gone.removeIf(p -> !counts(p));
        if (sight.live(reference.members()).isEmpty()) return new Verdict(Side.SETTLING, null);
        boolean agreed = reference.agreed() || sight.live(reference.previous()).isEmpty();
        Set<String> missed = agreed || !sight.most(reference.members(), sight.running::containsKey)
                ? reference.members()
                : reference.previous();
        if (!sight.most(missed, sight.running::containsKey)) return suspended(sight, missed);
        boolean certain = sight.most(reference.members(), sight::alive)
                && (agreed || uncontested(sight) && sight.most(reference.previous(), sight::alive));
        if (certain) {
            boolean settled = agreed
                    && sight.running.keySet().equals(reference.members())
                    && sight.running.keySet().stream().allMatch(p -> reference.equals(sight.held(p)));
            return new Verdict(Side.ALLOWED, null, settled);
        }
        return !agreed && split(sight) && !sight.running.keySet().containsAll(sight.live(reference.previous()))
                ? suspended(sight, reference.previous())
                : new Verdict(Side.SETTLING, null);
    }

    /** Whether no member seen supports another proposal of the same version. Caller holds the lock. */
    private boolean uncontested(Sight sight) {
        return sight.running.keySet().stream()
                .map(sight::held)
                .noneMatch(r -> r != null && r.version() == reference.version() && !r.equals(reference));
    }

    private Verdict suspended(Sight sight, Set<String> counted) {
        Set<String> live = sight.live(counted);
        String missing = live.stream()
                .filter(p -> !sight.running.containsKey(p))
                .map(p -> known.containsKey(p) ? known.get(p).toString() : "unknown")
                .sorted()
                .collect(Collectors.joining(", "));
        long seen = live.stream().filter(sight.running::containsKey).count();
        return new Verdict(
                Side.SUSPENDED,
                "suspended: this side sees " + seen + " of the " + live.size()
                        + " data members and needs more than half; missing: " + missing);
    }

    private boolean counts(String process) {
        return reference.members().contains(process) || reference.previous().contains(process);
    }

    /** Names the process of a member: a hash of its uuid, so that the reference of a large cluster stays short, and its generation. */
    static String process(MemberRecord record) {
        return name(record.uuid()) + "." + Long.toString(record.generation(), 36);
    }

    private static String name(String uuid) {
        long h = 0xcbf29ce484222325L;
        for (int i = 0; i < uuid.length(); i++) h = (h ^ uuid.charAt(i)) * 0x100000001b3L;
        return Long.toUnsignedString(h, 36);
    }
}

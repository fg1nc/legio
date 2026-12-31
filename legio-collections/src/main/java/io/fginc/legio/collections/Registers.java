package io.fginc.legio.collections;

import io.fginc.legio.EntryEvent.Type;
import io.fginc.legio.collections.Replicas.Change;
import io.fginc.legio.collections.Replicas.Slot;
import io.fginc.legio.spi.Versioned;
import java.nio.ByteBuffer;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.BitSet;
import java.util.Collection;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeSet;

/**
 * The versions held for one named map, counter or set, with a hash per {@value Replicas#BUCKETS}th of
 * its keys. Hold this object's monitor around every call. Methods that depend on the time take it as
 * {@code now}, in the milliseconds of this member's {@link io.fginc.legio.spi.Clock}.
 *
 * <p><b>Deadlines.</b> Only a map register, of owner {@code ""}, may have one. A version whose
 * deadline has passed is invisible at once; {@link #expire} then frees its value and leaves a marker:
 * the same version and deadline without the value. The marker still beats every older version.
 *
 * <p><b>When a marker can go.</b> A version with a deadline cannot come back once it has passed,
 * so its marker is only needed against the older versions it replaced. {@code hiddenUntil} is the latest
 * deadline among them, {@link #NEVER} as soon as one had none: such a marker stays, since a member cut
 * off for any time may still hold that value. The others go {@link #RETENTION_MILLIS} after the
 * last deadline. Merging takes the greatest {@code hiddenUntil}, like the greatest version, so members
 * agree whatever the order in which they learn of the versions.
 */
final class Registers {
    /** The instant of what never happens. */
    static final long NEVER = Long.MAX_VALUE;

    /**
     * How long a marker outlives the last deadline it covers. A write without a time to live made on
     * the other side of a cut longer than this, unknown to the member that wrote the later expired
     * value, becomes visible when the cut heals. The same on every member: they compare their contents
     * as of one instant.
     */
    static final long RETENTION_MILLIS = Duration.ofMinutes(10).toMillis();

    /** How long a marker no longer counted in the hashes stays, for the members whose clock is behind. */
    static final long DROP_DELAY_MILLIS = Duration.ofMinutes(1).toMillis();

    /**
     * Told of every change of what this member shows, under the monitor: must neither wait nor write. A
     * version that shows the same bytes as before, or that was never visible here, changes nothing.
     */
    @FunctionalInterface
    interface Changes {
        /**
         * @param type   {@code ADDED}, {@code UPDATED}, {@code REMOVED}, or {@code EXPIRED} when the value ended by
         *               a deadline: its own, noticed here, or that of a later value that expired on its way
         * @param before the value shown until now, or null
         * @param after  the value shown from now on, or null
         */
        void changed(ByteBuffer key, Type type, byte[] before, byte[] after);
    }

    /** The hash and the number of versions of each part. */
    record Parts(long[] hashes, int[] counts) {}

    /** What has to happen to a map register at {@code at}, and when it stops counting in the hashes. */
    private record Lifetime(long at, ByteBuffer key, long hiddenUntil, long countedUntil)
            implements Comparable<Lifetime> {
        @Override
        public int compareTo(Lifetime other) {
            int byTime = Long.compare(at, other.at);
            return byTime != 0 ? byTime : key.compareTo(other.key);
        }
    }

    /** The versions of one key, one per owner: a single one ({@code ""}) for a map key. */
    private static final class Cell {
        String[] owners = new String[0];
        Versioned[] versions = new Versioned[0];
        /** Null when the register never expires and its marker, if any, never goes. */
        Lifetime lifetime;

        Versioned get(String owner) {
            for (int i = 0; i < owners.length; i++) if (owners[i].equals(owner)) return versions[i];
            return null;
        }

        void put(String owner, Versioned version) {
            for (int i = 0; i < owners.length; i++) {
                if (owners[i].equals(owner)) {
                    versions[i] = version;
                    return;
                }
            }
            owners = Arrays.copyOf(owners, owners.length + 1);
            versions = Arrays.copyOf(versions, versions.length + 1);
            owners[owners.length - 1] = owner;
            versions[versions.length - 1] = version;
        }

        Versioned live(long now) {
            for (Versioned v : versions) if (visible(v, now)) return v;
            return null;
        }

        long hiddenUntil() {
            return lifetime == null ? NEVER : lifetime.hiddenUntil;
        }
    }

    /** The owner of the floor in the changes that members exchange. No process has this name. */
    private static final String FLOOR = "~destroyed";

    private static final ByteBuffer NO_KEY = ByteBuffer.allocate(0);

    /** Between a process and the destruction it knew of, in the owner of a total. */
    private static final char INCARNATION = '@';

    final String name;
    /** Whether the owners publish running totals, which a later version repeats whole. */
    private final boolean totals;
    /**
     * The last destruction of this structure, or null. No version that it covers is held, or taken from another
     * member. It never goes: a member cut off for any time may still hold some.
     */
    private Versioned floor;

    private final Changes listeners;
    private final Map<ByteBuffer, Cell> keys = new LinkedHashMap<>();
    private final long[] hashes = new long[Replicas.BUCKETS];
    private final int[] counts = new int[Replicas.BUCKETS];
    /** The lifetimes with something left to do, by date. */
    private final TreeSet<Lifetime> due = new TreeSet<>();

    Registers(String name, Changes listeners) {
        this.name = name;
        this.totals = name.startsWith(Counter.PREFIX);
        this.listeners = listeners;
    }

    /** The date of the last destruction, 0 when there was none. */
    long floor() {
        return floor == null ? 0 : floor.timestamp();
    }

    /** The owner under which {@code process} publishes its total since the last destruction. */
    String owner(String process) {
        return floor == null ? process : process + INCARNATION + Long.toString(floor.timestamp(), Character.MAX_RADIX);
    }

    /** Whether the total of {@code owner} belongs to a counter destroyed since. */
    boolean gone(String owner) {
        int at = owner.lastIndexOf(INCARNATION);
        long since = at < 0 ? 0 : Long.parseLong(owner, at + 1, owner.length(), Character.MAX_RADIX);
        return since < floor();
    }

    private boolean covered(String owner, Versioned version) {
        return floor != null && (totals ? gone(owner) : version.timestamp() <= floor.timestamp());
    }

    /** Whether a version is held, whoever sees it. */
    boolean holds() {
        return !keys.isEmpty();
    }

    /** The latest date held, that of the last destruction included; 0 when nothing is. */
    long latest() {
        long latest = floor();
        for (Cell cell : keys.values()) for (Versioned v : cell.versions) latest = Math.max(latest, v.timestamp());
        return latest;
    }

    /**
     * Destroys what was written until {@code destruction}, a removal, unless a later destruction is known. Each
     * visible key gives a change.
     *
     * @return the change to send, or null when nothing changed
     */
    Change raise(Versioned destruction, long now) {
        if (floor != null && !destruction.supersedes(floor)) return null;
        int bucket = bucket(NO_KEY);
        if (floor == null) counts[bucket]++;
        else hashes[bucket] -= hash(NO_KEY, FLOOR, floor, NEVER);
        floor = destruction;
        hashes[bucket] += hash(NO_KEY, FLOOR, floor, NEVER);
        for (ByteBuffer key : List.copyOf(keys.keySet())) purge(key, now);
        return floorChange();
    }

    private Change floorChange() {
        return new Change(new Slot(name, NO_KEY, FLOOR), floor, NEVER);
    }

    private void purge(ByteBuffer key, long now) {
        Cell cell = keys.get(key);
        boolean any = false;
        for (int i = 0; i < cell.owners.length; i++) any |= covered(cell.owners[i], cell.versions[i]);
        if (!any) return;
        byte[] before = shown(cell, now);
        int bucket = bucket(key);
        for (int i = 0; i < cell.owners.length; i++) {
            counts[bucket]--;
            hashes[bucket] -= hash(key, cell.owners[i], cell.versions[i], cell.hiddenUntil());
        }
        if (cell.lifetime != null) due.remove(cell.lifetime);
        keys.remove(key);
        for (int i = 0; i < cell.owners.length; i++) {
            if (!covered(cell.owners[i], cell.versions[i]))
                put(key, cell.owners[i], cell.versions[i], cell.hiddenUntil());
        }
        byte[] after = shown(keys.get(key), now);
        if (before != null && after == null) listeners.changed(key, Type.REMOVED, before, null);
    }

    /** The version held, visible or not, or null. */
    Versioned get(ByteBuffer key, String owner) {
        Cell cell = keys.get(key);
        return cell == null ? null : cell.get(owner);
    }

    /** The visible version of {@code key}, whoever wrote it, or null. */
    Versioned live(ByteBuffer key, long now) {
        Cell cell = keys.get(key);
        return cell == null ? null : cell.live(now);
    }

    /** Every version of {@code key}, markers included; read only. */
    Collection<Versioned> versions(ByteBuffer key) {
        Cell cell = keys.get(key);
        return cell == null ? List.of() : Arrays.asList(cell.versions);
    }

    /** The owners whose version of {@code key} is not a removal. */
    List<String> liveOwners(ByteBuffer key) {
        Cell cell = keys.get(key);
        List<String> owners = new ArrayList<>();
        if (cell != null) {
            for (int i = 0; i < cell.owners.length; i++) if (!cell.versions[i].removed()) owners.add(cell.owners[i]);
        }
        return owners;
    }

    /** The visible keys and their values, in a copy. */
    Map<ByteBuffer, byte[]> entries(long now) {
        Map<ByteBuffer, byte[]> entries = new LinkedHashMap<>();
        keys.forEach((key, cell) -> {
            Versioned live = cell.live(now);
            if (live != null) entries.put(key, live.value());
        });
        return entries;
    }

    int size(long now) {
        int n = 0;
        for (Cell cell : keys.values()) if (cell.live(now) != null) n++;
        return n;
    }

    /** How many versions are held, markers included. */
    int held() {
        return Arrays.stream(counts).sum();
    }

    /** Stores a write of this member, dated after what it holds; returns the change to send. */
    Change write(ByteBuffer key, String owner, Versioned version, long now) {
        Cell cell = keys.get(key);
        Versioned old = cell == null ? null : cell.get(owner);
        byte[] before = shown(cell, now);
        long hiddenUntil;
        if (old == null) {
            // A removal of an unknown key may target a value this member has not received yet.
            hiddenUntil = version.removed() ? NEVER : 0;
        } else {
            expire(cell, now);
            hiddenUntil = Math.max(cell.hiddenUntil(), deadline(old));
        }
        put(key, owner, version, hiddenUntil);
        tell(key, before, now);
        return change(key, owner, version, keys.get(key));
    }

    private static byte[] shown(Cell cell, long now) {
        Versioned live = cell == null ? null : cell.live(now);
        return live == null ? null : live.value();
    }

    /** Reports the change of what this member shows for {@code key}, if any, since it showed {@code before}. */
    private void tell(ByteBuffer key, byte[] before, long now) {
        Cell cell = keys.get(key);
        byte[] after = shown(cell, now);
        if (Arrays.equals(before, after)) return;
        Type type;
        if (before == null) {
            type = Type.ADDED;
        } else if (after != null) {
            type = Type.UPDATED;
        } else {
            Versioned winner = cell.get("");
            type = winner == null || winner.expiry().none() ? Type.REMOVED : Type.EXPIRED;
        }
        listeners.changed(key, type, before, after);
    }

    /** Keeps whichever of the held and the received version wins, whatever the order of arrival. */
    void merge(Change change, long now) {
        if (change.slot().owner().equals(FLOOR)) {
            if (change.version().removed()) raise(change.version(), now);
            return;
        }
        if (covered(change.slot().owner(), change.version())) return;
        ByteBuffer key = change.slot().key();
        Cell cell = keys.get(key);
        if (cell != null) expire(cell, now);
        byte[] before = shown(cell, now);
        settle(change, now);
        tell(key, before, now);
    }

    private void settle(Change change, long now) {
        ByteBuffer key = change.slot().key();
        String owner = change.slot().owner();
        Versioned next = change.version();
        boolean past = next.expiry().expiresAtMillis() != 0
                && (next.removed() || next.expiry().ttlExpired(now));
        Cell cell = keys.get(key);
        Versioned old = cell == null ? null : cell.get(owner);
        if (old == null) {
            if (dropAt(countedUntil(next, change.hiddenUntil())) > now)
                put(key, owner, past ? marker(next) : next, change.hiddenUntil());
            return;
        }
        long held = cell.hiddenUntil();
        if (next.supersedes(old)) {
            put(key, owner, past ? marker(next) : next, Math.max(change.hiddenUntil(), Math.max(held, deadline(old))));
        } else if (old.supersedes(next)) {
            hide(key, owner, old, held, Math.max(change.hiddenUntil(), deadline(next)));
        } else if (next.removed() && next.expiry().none()) {
            put(key, owner, next, Math.max(change.hiddenUntil(), held));
        } else {
            // The same version: each member judges its deadline on its own clock.
            hide(key, owner, old, held, change.hiddenUntil());
        }
    }

    private void hide(ByteBuffer key, String owner, Versioned version, long held, long hiddenUntil) {
        if (hiddenUntil > held) put(key, owner, version, hiddenUntil);
    }

    /**
     * Expires the values and drops the markers whose time has come, {@code limit} at most; returns
     * whether some are left.
     */
    boolean expire(long now, int limit) {
        for (int i = 0; !due.isEmpty() && due.first().at <= now; i++) {
            if (i == limit) return true;
            Lifetime next = due.first();
            Cell cell = keys.get(next.key);
            if (!expire(cell, now)) drop(next, cell.get(""));
        }
        return false;
    }

    /** Turns the value of a map register into a marker if its deadline has passed; returns whether it did. */
    private boolean expire(Cell cell, long now) {
        if (cell.lifetime == null) return false;
        Versioned v = cell.get("");
        if (v.removed() || !v.expiry().ttlExpired(now)) return false;
        ByteBuffer key = cell.lifetime.key;
        put(key, "", marker(v), cell.lifetime.hiddenUntil);
        listeners.changed(key, Type.EXPIRED, v.value(), null);
        return true;
    }

    private void drop(Lifetime lifetime, Versioned marker) {
        int bucket = bucket(lifetime.key);
        counts[bucket]--;
        hashes[bucket] -= hash(lifetime.key, "", marker, lifetime.hiddenUntil);
        due.remove(lifetime);
        keys.remove(lifetime.key);
    }

    private void put(ByteBuffer key, String owner, Versioned version, long hiddenUntil) {
        Cell cell = keys.computeIfAbsent(key, k -> new Cell());
        int bucket = bucket(key);
        Versioned old = cell.get(owner);
        if (old == null) counts[bucket]++;
        else hashes[bucket] -= hash(key, owner, old, cell.hiddenUntil());
        if (cell.lifetime != null) due.remove(cell.lifetime);
        cell.put(owner, version);
        cell.lifetime = lifetime(key, version, hiddenUntil);
        if (cell.lifetime != null && cell.lifetime.at != NEVER) due.add(cell.lifetime);
        hashes[bucket] += hash(key, owner, version, cell.hiddenUntil());
    }

    private static Lifetime lifetime(ByteBuffer key, Versioned version, long hiddenUntil) {
        long expiresAt = version.expiry().expiresAtMillis();
        if (expiresAt == 0 && (!version.removed() || hiddenUntil == NEVER)) return null;
        long countedUntil = countedUntil(version, hiddenUntil);
        return new Lifetime(version.removed() ? dropAt(countedUntil) : expiresAt, key, hiddenUntil, countedUntil);
    }

    /** From when every member leaves this version out of the comparison; the same on each. */
    private static long countedUntil(Versioned version, long hiddenUntil) {
        long until = Math.max(Math.max(hiddenUntil, deadline(version)), version.writeMillis());
        return until > NEVER - RETENTION_MILLIS - DROP_DELAY_MILLIS ? NEVER : until + RETENTION_MILLIS;
    }

    private static long dropAt(long countedUntil) {
        return countedUntil == NEVER ? NEVER : countedUntil + DROP_DELAY_MILLIS;
    }

    /** From when {@code version} cannot be visible anywhere: 0 for a removal, {@link #NEVER} without deadline. */
    private static long deadline(Versioned version) {
        long expiresAt = version.expiry().expiresAtMillis();
        if (expiresAt != 0) return expiresAt;
        return version.removed() ? 0 : NEVER;
    }

    /** {@code version} without its value. It keeps its deadline, which tells it from a removal. */
    private static Versioned marker(Versioned version) {
        return new Versioned(null, version.timestamp(), version.writer(), version.expiry());
    }

    private static boolean visible(Versioned version, long now) {
        return !version.removed() && !version.expiry().ttlExpired(now);
    }

    private Change change(ByteBuffer key, String owner, Versioned version, Cell cell) {
        return new Change(new Slot(name, key, owner), version, cell.hiddenUntil());
    }

    /** The contents of {@code buckets}, in changes. */
    List<Change> contents(BitSet buckets) {
        List<Change> changes = new ArrayList<>();
        if (floor != null && buckets.get(bucket(NO_KEY))) changes.add(floorChange());
        keys.forEach((key, cell) -> {
            if (!buckets.get(bucket(key))) return;
            for (int i = 0; i < cell.owners.length; i++)
                changes.add(change(key, cell.owners[i], cell.versions[i], cell));
        });
        return changes;
    }

    /** The parts as a member whose clock reads {@code horizon} counts them, in a copy. */
    Parts parts(long horizon) {
        Parts parts = new Parts(hashes.clone(), counts.clone());
        for (Lifetime lifetime : due) {
            if (lifetime.at - DROP_DELAY_MILLIS > horizon) break;
            if (lifetime.countedUntil > horizon) continue;
            int bucket = bucket(lifetime.key);
            parts.counts[bucket]--;
            parts.hashes[bucket] -= hash(lifetime.key, "", get(lifetime.key, ""), lifetime.hiddenUntil);
        }
        return parts;
    }

    /** Bucket of a key: where its hash puts it among the {@value Replicas#BUCKETS} parts of its structure. */
    private static int bucket(ByteBuffer key) {
        return (int) (mix(bytesHash(key, 0x9E3779B97F4A7C15L)) >>> 58);
    }

    private static long bytesHash(ByteBuffer key, long seed) {
        long h = seed;
        for (int i = key.position(); i < key.limit(); i++) h = (h ^ (key.get(i) & 0xFF)) * 0x100000001B3L;
        return h;
    }

    /**
     * A 64-bit hash of one version of one slot; a part's hash is the sum of its slots' hashes. A version
     * with a deadline hashes the same with its value and as a marker, so members that expire it a moment
     * apart have nothing to exchange.
     */
    private static long hash(ByteBuffer key, String owner, Versioned v, long hiddenUntil) {
        long h = mix(bytesHash(key, 0xCBF29CE484222325L));
        h = mix(h ^ owner.hashCode());
        h = mix(h ^ v.timestamp());
        h = mix(h ^ v.writer().hashCode());
        if (hiddenUntil != NEVER) h = mix(h ^ hiddenUntil);
        long expiresAt = v.expiry().expiresAtMillis();
        if (expiresAt != 0) return mix(h ^ ~expiresAt);
        return mix(h ^ (v.value() == null ? -1 : Arrays.hashCode(v.value())));
    }

    /** The finalizer of MurmurHash3: spreads every input bit over the result. */
    private static long mix(long h) {
        h ^= h >>> 33;
        h *= 0xFF51AFD7ED558CCDL;
        h ^= h >>> 33;
        h *= 0xC4CEB9FE1A85EC53L;
        return h ^ (h >>> 33);
    }
}

package io.fginc.legio.collections;

import io.fginc.legio.ListenerRegistration;
import io.fginc.legio.Member;
import io.fginc.legio.MemberContext;
import io.fginc.legio.api.CounterSession;
import io.fginc.legio.api.LegioException;
import io.fginc.legio.api.StaleReplicaException;
import io.fginc.legio.engine.Codec;
import io.fginc.legio.engine.Fields;
import io.fginc.legio.engine.PeerReplication;
import io.fginc.legio.spi.BoundedInput;
import io.fginc.legio.spi.Expiry;
import io.fginc.legio.spi.Versioned;
import java.io.DataInput;
import java.io.DataOutput;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.BitSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.function.Consumer;
import java.util.function.Function;

/**
 * Small fully replicated collections. A map key has a single LWW register. A counter has one
 * single-writer running total per process: a member restarted under the same identity starts a
 * new total and never overwrites the one of its earlier process. An observed-remove set has one
 * register per (element, process): removal invalidates only the exact additions observed locally.
 * No removal marker can be discarded safely while a disconnected member may still return, unless
 * everything it hides had a deadline ({@link Registers}).
 *
 * <p>A map write may carry a deadline: the date of the write plus its time to live. Every member holds
 * the same instant and compares it to its own clock. Once a second, a member that holds deadlines frees
 * the values that expired and the markers no longer needed; it looks only at those that are due.
 *
 * <p>Each named structure has its own lock and index, so an operation costs what its own
 * structure holds, never what the others hold. Changes are pushed to every member as they happen;
 * every sync interval, a member sends each other member a digest of its contents (a hash per name
 * and per {@value #BUCKETS}th of the keys). Both sides of that exchange then push each other only
 * the parts whose hash differs, so that a lost change comes back whichever of the two asks first.
 */
final class Replicas implements PeerReplication {
    private static final int PIECE_BYTES = 1 << 20;

    record Slot(String name, ByteBuffer key, String owner) {}

    /** @param hiddenUntil see {@link Registers}; travels with the versions that have a deadline and with removals */
    record Change(Slot slot, Versioned version, long hiddenUntil) {
        private static boolean carriesHiddenUntil(Versioned version) {
            return version.removed() || !version.expiry().none();
        }
    }

    /** Fewest encoded bytes of a {@link Change}: its four lengths, stamp and flags. */
    private static final int CHANGE_BYTES = 25;

    /** Parts of a structure that are compared, and resent, separately. */
    static final int BUCKETS = 64;

    private static final Duration EXPIRY_PERIOD = Duration.ofSeconds(1);
    /** Entries expired per hold of a structure's lock. */
    private static final int EXPIRY_CHUNK = 1_000;

    record Batch(List<Change> changes) implements Codec.Writer {
        static Batch read(DataInput in) throws IOException {
            int n = BoundedInput.count(in, CHANGE_BYTES);
            List<Change> changes = new ArrayList<>(n);
            for (int i = 0; i < n; i++) {
                Slot slot = new Slot(
                        new String(Fields.readBytes(in), StandardCharsets.UTF_8),
                        ByteBuffer.wrap(Fields.readBytes(in)),
                        in.readUTF());
                Versioned version = Fields.readVersioned(in);
                if (version.expiry().maxIdleMillis() != 0
                        || version.expiry().expiresAtMillis() != 0 && !slot.owner.isEmpty())
                    throw new IOException("Malformed message: unexpected expiry");
                long hiddenUntil = Change.carriesHiddenUntil(version) ? in.readLong() : Registers.NEVER;
                if (hiddenUntil < 0 || hiddenUntil != Registers.NEVER && !slot.owner.isEmpty())
                    throw new IOException("Malformed message: unexpected deadline");
                changes.add(new Change(slot, version, hiddenUntil));
            }
            return new Batch(changes);
        }

        @Override
        public void write(DataOutput out) throws IOException {
            out.writeInt(changes.size());
            for (Change c : changes) {
                Fields.writeBytes(out, c.slot.name.getBytes(StandardCharsets.UTF_8));
                Fields.writeBytes(out, c.slot.key.array());
                out.writeUTF(c.slot.owner);
                Fields.writeVersioned(out, c.version);
                if (Change.carriesHiddenUntil(c.version)) out.writeLong(c.hiddenUntil);
            }
        }
    }

    /** The hash of one part of a structure, as its sender holds it. */
    record Part(String name, int bucket, long hash) {
        /** Orders parts by name, then bucket, as digests list them. */
        int compareTo(String otherName, int otherBucket) {
            int byName = name.compareTo(otherName);
            return byName != 0 ? byName : Integer.compare(bucket, otherBucket);
        }
    }

    /** Fewest encoded bytes of a {@link Part}: a length, the bucket and the hash. */
    private static final int PART_BYTES = 4 + 4 + 8;

    /**
     * The non-empty parts its sender holds, by name then bucket, and the identity of that sender.
     * Hashes leave out the markers no longer needed at {@code horizon}, the sender's clock when it
     * computed them: the receiver leaves out the same ones, whether or not it dropped them.
     * A digest covers the parts from its first to its last one, and from the very first part when
     * {@code first}, up to the very last one when {@code last}: a part of that range it does not list
     * is empty at its sender. Parts out of order only make the receiver push more, or less, this
     * time. The receiver pushes its own contents of the parts of the range it holds
     * otherwise to the sender, and answers with the listed parts among them, with its own hashes; the
     * sender then pushes its contents of those parts in turn.
     */
    record Digest(String sender, long horizon, boolean first, boolean last, List<Part> parts) implements Codec.Writer {
        static Digest read(DataInput in) throws IOException {
            String sender = in.readUTF();
            long horizon = in.readLong();
            boolean first = in.readBoolean();
            boolean last = in.readBoolean();
            int n = BoundedInput.count(in, PART_BYTES);
            List<Part> parts = new ArrayList<>(n);
            for (int i = 0; i < n; i++) {
                String name = new String(Fields.readBytes(in), StandardCharsets.UTF_8);
                int bucket = in.readInt();
                if (bucket < 0 || bucket >= BUCKETS) throw new IOException("Malformed message: bucket " + bucket);
                parts.add(new Part(name, bucket, in.readLong()));
            }
            return new Digest(sender, horizon, first, last, parts);
        }

        /** An answer: the listed parts its sender holds otherwise, covering nothing else. */
        static Digest answer(String sender, long horizon, List<Part> parts) {
            return new Digest(sender, horizon, false, false, parts);
        }

        /** Whether this digest covers part {@code bucket} of {@code name}. */
        boolean covers(String name, int bucket) {
            if (parts.isEmpty()) return first && last;
            if (!first && parts.getFirst().compareTo(name, bucket) > 0) return false;
            return last || parts.getLast().compareTo(name, bucket) >= 0;
        }

        @Override
        public void write(DataOutput out) throws IOException {
            out.writeUTF(sender);
            out.writeLong(horizon);
            out.writeBoolean(first);
            out.writeBoolean(last);
            out.writeInt(parts.size());
            for (Part p : parts) {
                Fields.writeBytes(out, p.name.getBytes(StandardCharsets.UTF_8));
                out.writeInt(p.bucket);
                out.writeLong(p.hash);
            }
        }
    }

    private final Map<String, Registers> state = new ConcurrentHashMap<>();
    /** Called under the monitor of the structure they follow. */
    private final Map<String, List<LocalListener>> listeners = new ConcurrentHashMap<>();

    private final MemberContext member;
    private final Channel channel;
    private final java.util.concurrent.atomic.AtomicBoolean active = new java.util.concurrent.atomic.AtomicBoolean();
    private final String self;
    /** Owner of this process's counter totals and set additions, and writer of its map versions. */
    private final String process;

    private final java.util.concurrent.atomic.AtomicBoolean expiring = new java.util.concurrent.atomic.AtomicBoolean();
    private volatile boolean stopped;

    Replicas(MemberContext member, Channel channel) {
        this.member = member;
        this.channel = channel;
        self = member.self().uuid();
        process = self + "/" + member.newId();
    }

    void activate() {
        if (active.compareAndSet(false, true)) channel.repeat(this::sync);
    }

    @Override
    public void receive(byte[] changes) {
        var batch = Codec.decodeExact(changes, Batch::read);
        if (!batch.changes.isEmpty()) activate();
        merge(batch.changes);
    }

    @Override
    public byte[] compare(byte[] summary) {
        var request = Codec.decodeExact(summary, Digest::read);
        return Codec.encode(differences(request));
    }

    @Override
    public void stop() {
        stopped = true;
    }

    private void checkRunning() {
        if (stopped) throw new LegioException("Legio node is stopped");
        if (channel.inMaintenance()) throw new LegioException("Member in maintenance");
    }

    private Registers structure(String name) {
        return state.computeIfAbsent(
                name,
                n -> new Registers(n, (key, type, before, after) -> {
                    var local = listeners.get(n);
                    if (local != null) for (LocalListener l : local) l.offer(key, type, before, after);
                }));
    }

    /**
     * Hands the later changes of what this member shows of {@code name} to {@code sink}.
     *
     * @param only   the key to follow, {@code null} for all
     * @param values whether {@code sink} reads the values
     */
    ListenerRegistration listen(String name, byte[] only, boolean values, LocalListener.Sink sink) {
        var listener =
                new LocalListener(name, member.scheduler(), only == null ? null : ByteBuffer.wrap(only), values, sink);
        synchronized (structure(name)) {
            checkRunning();
            listeners.compute(name, (n, list) -> {
                List<LocalListener> all = list == null ? new CopyOnWriteArrayList<>() : list;
                all.add(listener);
                return all;
            });
        }
        return () -> {
            listener.close();
            listeners.computeIfPresent(name, (n, list) -> {
                list.remove(listener);
                return list.isEmpty() ? null : list;
            });
        };
    }

    private long now() {
        return member.clock().millis();
    }

    /** Starts the expiry of the entries, if this is the first {@code change} that needs it. */
    private void watch(Change change) {
        boolean ends = !change.version.expiry().none() || change.hiddenUntil != Registers.NEVER;
        if (ends && expiring.compareAndSet(false, true)) member.scheduler().repeat(EXPIRY_PERIOD, this::expire);
    }

    private void expire() {
        for (Registers s : state.values()) {
            for (boolean more = true; more && !stopped; ) {
                synchronized (s) {
                    more = s.expire(now(), EXPIRY_CHUNK);
                }
            }
        }
    }

    private void merge(List<Change> changes) {
        Registers s = null;
        for (Change c : changes) {
            if (s == null || !s.name.equals(c.slot.name)) s = structure(c.slot.name);
            synchronized (s) {
                channel.requireWritable();
                s.merge(c, now());
            }
            watch(c);
        }
    }

    /**
     * The parts {@code digest} lists that this member holds otherwise, with its own hashes. Pushes its
     * own contents of those parts, and of the non-empty parts of the digest's range it does not list,
     * to the sender first: the answer, or the sender's push that follows it, may be lost, and the
     * sender may be the one that missed a change.
     */
    private Digest differences(Digest digest) {
        List<Part> differ = new ArrayList<>();
        List<Part> push = new ArrayList<>();
        Map<String, BitSet> listed = new LinkedHashMap<>();
        Map<String, Registers.Parts> held = new LinkedHashMap<>();
        for (Registers s : state.values()) {
            synchronized (s) {
                held.put(s.name, s.parts(digest.horizon));
            }
        }
        for (Part p : digest.parts) {
            listed.computeIfAbsent(p.name, n -> new BitSet(BUCKETS)).set(p.bucket);
            Registers.Parts own = held.get(p.name);
            boolean empty = own == null || own.counts()[p.bucket] == 0;
            if (!empty && own.hashes()[p.bucket] == p.hash) continue;
            differ.add(new Part(p.name, p.bucket, empty ? 0 : own.hashes()[p.bucket]));
        }
        push.addAll(differ);
        held.forEach((name, own) -> {
            BitSet seen = listed.getOrDefault(name, new BitSet(BUCKETS));
            for (int b = 0; b < BUCKETS; b++) {
                if (own.counts()[b] != 0 && !seen.get(b) && digest.covers(name, b))
                    push.add(new Part(name, b, own.hashes()[b]));
            }
        });
        if (!push.isEmpty() && !stopped) {
            for (Member m : channel.peers()) {

                if (m.uuid().equals(digest.sender)) repair(m, push);
            }
        }
        return Digest.answer(self, digest.horizon, differ);
    }

    /** Pushes to {@code member} this member's contents of {@code parts}. */
    private void repair(Member member, List<Part> parts) {
        if (!channel.peers().contains(member)) return;
        Map<String, BitSet> buckets = new LinkedHashMap<>();
        for (Part p : parts)
            buckets.computeIfAbsent(p.name, n -> new BitSet(BUCKETS)).set(p.bucket);
        List<Change> changes = new ArrayList<>();
        buckets.forEach((name, wanted) -> {
            Registers s = state.get(name);
            if (s == null) return;
            synchronized (s) {
                changes.addAll(s.contents(wanted));
            }
        });
        for (Batch batch : cut(changes, Replicas::bytes, Batch::new)) channel.send(member, Codec.encode(batch));
    }

    /** {@code items} in messages of {@link #PIECE_BYTES} at most past their first item. */
    private static <T, M> List<M> cut(
            List<T> items, java.util.function.ToLongFunction<T> size, Function<List<T>, M> message) {
        List<M> messages = new ArrayList<>();
        List<T> current = new ArrayList<>();
        long bytes = 0;
        for (T item : items) {
            long n = size.applyAsLong(item);
            if (!current.isEmpty() && bytes + n > PIECE_BYTES) {
                messages.add(message.apply(current));
                current = new ArrayList<>();
                bytes = 0;
            }
            current.add(item);
            bytes += n;
        }
        if (!current.isEmpty()) messages.add(message.apply(current));
        return messages;
    }

    /** The whole state, in batches of {@link #PIECE_BYTES} at most past their first change. */
    List<Batch> snapshot() {
        BitSet all = new BitSet(BUCKETS);
        all.set(0, BUCKETS);
        List<Change> changes = new ArrayList<>();
        for (Registers s : state.values()) {
            synchronized (s) {
                changes.addAll(s.contents(all));
            }
        }
        return cut(changes, Replicas::bytes, Batch::new);
    }

    /**
     * The hash of every non-empty part, by name then bucket, in digests of {@link
     * #PIECE_BYTES} at most that cover every part between them; none when this member holds
     * nothing.
     */
    List<Digest> digests() {
        long horizon = now();
        List<Part> parts = new ArrayList<>();
        List<Registers> structures = new ArrayList<>(state.values());
        structures.sort(java.util.Comparator.comparing(s -> s.name));
        for (Registers s : structures) {
            Registers.Parts own;
            synchronized (s) {
                own = s.parts(horizon);
            }
            for (int b = 0; b < BUCKETS; b++) if (own.counts()[b] != 0) parts.add(new Part(s.name, b, own.hashes()[b]));
        }
        List<List<Part>> pieces = cut(parts, p -> PART_BYTES + 3L * p.name.length(), list -> list);
        List<Digest> digests = new ArrayList<>(pieces.size());
        for (int i = 0; i < pieces.size(); i++)
            digests.add(new Digest(self, horizon, i == 0, i == pieces.size() - 1, pieces.get(i)));
        return digests;
    }

    /** About the encoded bytes of {@code change}. */
    private static long bytes(Change change) {
        Versioned v = change.version;
        return 2L * CHANGE_BYTES
                + 3L * change.slot.name.length()
                + change.slot.key.remaining()
                + 3L * change.slot.owner.length()
                + (v.value() == null ? 0 : v.value().length)
                + (v.writer() == null ? 0 : 3L * v.writer().length());
    }

    /**
     * Repairs missed changes and bootstraps new members. Each other member gets a digest, pushes back
     * its contents of the parts it holds otherwise and answers with those this member listed; this
     * member's contents of those parts are then pushed to it. A cluster in agreement exchanges only
     * digests. Never waits under a structure's lock.
     */
    private void sync() {
        if (stopped || channel.inMaintenance()) return;
        var peers = channel.peers();
        for (Digest part : digests()) {
            byte[] digest = Codec.encode(part);
            for (Member peer : peers) {
                channel.request(peer, digest).thenAccept(answer -> {
                    var differ = Codec.decodeExact(answer, Digest::read);
                    if (!differ.parts.isEmpty() && !stopped) repair(peer, differ.parts);
                });
            }
        }
    }

    @Override
    public void leaving() {
        if (state.isEmpty()) return;
        var peers = channel.peers();
        for (Batch part : snapshot()) {
            byte[] batch = Codec.encode(part);
            for (Member peer : peers) {
                try {
                    channel.confirm(peer, batch);
                } catch (IOException ignored) {
                    // Graceful shutdown is best effort. Maintenance requires confirmation below.
                }
            }
        }
    }

    @Override
    public void confirmCopies() throws IOException {
        if (state.isEmpty()) return;
        var peers = channel.peers().stream().filter(peer -> !peer.lite()).toList();
        for (Batch part : snapshot()) {
            byte[] batch = Codec.encode(part);
            for (Member peer : peers) channel.confirm(peer, batch);
        }
    }

    private void publish(List<Change> changes) {
        if (changes.isEmpty()) return;
        byte[] batch = Codec.encode(new Batch(changes));
        for (Member peer : channel.peers()) channel.send(peer, batch);
    }

    public byte[] get(String name, byte[] key) {
        checkRunning();
        Registers s = state.get(name);
        if (s == null) return null;
        synchronized (s) {
            return value(s.live(ByteBuffer.wrap(key), now()));
        }
    }

    private static byte[] value(Versioned live) {
        return live == null ? null : live.value();
    }

    /**
     * Writes {@code value} ({@code null}: removes), expiring {@code ttlMillis} after the date of this
     * write (0: never); returns the value it replaces, or null.
     */
    public byte[] put(String name, byte[] key, byte[] value, long ttlMillis) {
        ByteBuffer k = ByteBuffer.wrap(key);
        Registers s = structure(name);
        byte[] previous;
        Change change;
        synchronized (s) {
            checkRunning();
            channel.requireWritable();
            long now = now();
            previous = value(s.live(k, now));
            change = write(s, k, value, ttlMillis, now);
        }
        watch(change);
        publish(List.of(change));
        return previous;
    }

    /**
     * Like {@link #put}, but only if this member's copy holds exactly {@code expected} ({@code null}:
     * absent or expired), in one step on this member; returns whether it wrote. Like every write, it
     * then competes with the other members' writes by timestamp.
     */
    public boolean putIf(String name, byte[] key, byte[] expected, byte[] value, long ttlMillis) {
        ByteBuffer k = ByteBuffer.wrap(key);
        Registers s = structure(name);
        Change change;
        synchronized (s) {
            checkRunning();
            channel.requireWritable();
            long now = now();
            if (!Arrays.equals(value(s.live(k, now)), expected)) return false;
            change = write(s, k, value, ttlMillis, now);
        }
        watch(change);
        publish(List.of(change));
        return true;
    }

    /** Refuses an entry larger than one message carries ({@link Channel#maxItemBytes()}). */
    private Change write(Registers s, ByteBuffer key, byte[] value, long ttlMillis, long now) {
        long bytes = (long) key.remaining() + (value == null ? 0 : value.length);
        if (bytes > channel.maxItemBytes()) {
            throw new IllegalArgumentException("An entry of " + bytes + " bytes (key and value) is larger than one"
                    + " message between members carries, " + channel.maxItemBytes()
                    + " bytes (maxMessageBytes, LEGIO_MAX_MESSAGE_BYTES)");
        }
        long time = after(s, s.get(key, ""));
        long written = MemberContext.physicalMillis(time);
        Expiry expiry =
                ttlMillis == 0 ? Expiry.NONE : new Expiry(written + Math.min(ttlMillis, Long.MAX_VALUE - written), 0);
        return s.write(key, "", new Versioned(value, time, process, expiry), now);
    }

    /** The timestamp of a write that replaces {@code previous}, expired or not, or null. */
    private long after(Registers s, Versioned previous) {
        long time = Math.max(member.timestamp(), s.floor() + 1);
        return previous == null ? time : Math.max(time, previous.timestamp() + 1);
    }

    /** The live keys of {@code name} and their values, in a copy. */
    public Map<ByteBuffer, byte[]> entries(String name) {
        checkRunning();
        Registers s = state.get(name);
        if (s == null) return new LinkedHashMap<>();
        synchronized (s) {
            return s.entries(now());
        }
    }

    /** How many live keys {@code name} has, without copying them. */
    public int size(String name) {
        checkRunning();
        Registers s = state.get(name);
        if (s == null) return 0;
        synchronized (s) {
            return s.size(now());
        }
    }

    /** Whether {@code key} is live in {@code name}, whoever wrote it. */
    public boolean contains(String name, byte[] key) {
        checkRunning();
        Registers s = state.get(name);
        if (s == null) return false;
        synchronized (s) {
            return s.live(ByteBuffer.wrap(key), now()) != null;
        }
    }

    private static final ByteBuffer TOTAL = ByteBuffer.allocate(0);

    public long total(String name) {
        checkRunning();
        Registers s = state.get(name);
        if (s == null) return 0;
        synchronized (s) {
            return sum(s);
        }
    }

    private static long sum(Registers s) {
        long sum = 0;
        for (Versioned v : s.versions(TOTAL)) {
            if (v.value() != null && v.value().length == Long.BYTES)
                sum += ByteBuffer.wrap(v.value()).getLong();
        }
        return sum;
    }

    /** The total of this copy and what it includes, if it holds everything {@code seen}. */
    CounterSession.Reading read(String name, Seen seen) {
        checkRunning();
        Registers s = state.get(name);
        if (s == null) {
            requireSeen(name, seen, null);
            return new CounterSession.Reading(0, "");
        }
        synchronized (s) {
            requireSeen(name, seen, s);
            return reading(s);
        }
    }

    private static CounterSession.Reading reading(Registers s) {
        return new CounterSession.Reading(sum(s), Seen.of(s.versions(TOTAL)).text());
    }

    /**
     * @param name of the structure, {@code counter/} included
     * @param s    this copy, or null
     */
    private static void requireSeen(String name, Seen seen, Registers s) {
        // What was seen of a counter destroyed since is not awaited.
        if (!seen.heldBy(owner -> s != null && s.gone(owner), owner -> s == null ? null : s.get(TOTAL, owner)))
            throw new StaleReplicaException(name.substring(name.indexOf('/') + 1), null);
    }

    public long add(String name, long delta) {
        return add(name, delta, s -> {}, Replicas::sum);
    }

    /** Adds and reads in one step, if this copy holds everything {@code seen}. Otherwise changes nothing. */
    CounterSession.Reading add(String name, long delta, Seen seen) {
        return add(name, delta, s -> requireSeen(name, seen, s), Replicas::reading);
    }

    /** {@code check} runs before the change and {@code answer} after it, under the lock of the counter. */
    private <T> T add(String name, long delta, Consumer<Registers> check, Function<Registers, T> answer) {
        Registers s = structure(name);
        Change change;
        T result;
        synchronized (s) {
            checkRunning();
            channel.requireWritable();
            check.accept(s);
            String owner = s.owner(process);
            Versioned old = s.get(TOTAL, owner);
            long value = old == null ? 0 : ByteBuffer.wrap(old.value()).getLong();
            Versioned version = new Versioned(
                    ByteBuffer.allocate(Long.BYTES).putLong(value + delta).array(), after(s, old), owner);
            change = s.write(TOTAL, owner, version, now());
            result = answer.apply(s);
        }
        publish(List.of(change));
        return result;
    }

    /**
     * Removes everything that {@code name} holds, for good: a member that comes back with an older version loses it.
     * Returns once the members that answer know it.
     *
     * @return whether this copy showed something
     */
    boolean destroy(String name) {
        Registers s = structure(name);
        Change change;
        boolean existed;
        synchronized (s) {
            checkRunning();
            channel.requireWritable();
            if (s.floor() != 0 && !s.holds()) return false;
            existed = s.size(now()) > 0;
            long time = Math.max(member.timestamp(), s.latest() + 1);
            change = s.raise(new Versioned(null, time, process), now());
        }
        byte[] batch = Codec.encode(new Batch(List.of(change)));
        for (Member peer : channel.peers()) {
            try {
                channel.confirm(peer, batch);
            } catch (IOException later) {
                // the exchange of digests brings it to this member
            }
        }
        return existed;
    }

    /** The structures of {@code prefix} that show something here, without it. */
    List<String> names(String prefix) {
        checkRunning();
        List<String> names = new ArrayList<>();
        for (Registers s : state.values()) {
            if (!s.name.startsWith(prefix)) continue;
            synchronized (s) {
                if (s.size(now()) > 0) names.add(s.name.substring(prefix.length()));
            }
        }
        return names;
    }

    /** How many listeners of this member follow {@code name}. */
    int listeners(String name) {
        List<LocalListener> local = listeners.get(name);
        return local == null ? 0 : local.size();
    }

    public boolean updateSet(String name, byte[] key, boolean add) {
        ByteBuffer element = ByteBuffer.wrap(key);
        Registers s = structure(name);
        List<Change> changes = new ArrayList<>();
        boolean present = false;
        synchronized (s) {
            checkRunning();
            channel.requireWritable();
            long now = now();
            for (String owner : s.liveOwners(element)) {
                present = true;
                if (!add)
                    changes.add(s.write(element, owner, s.get(element, owner).asRemoved(), now));
            }
            // Even a redundant add must survive a concurrent remove on another member.
            if (add) {
                var version = new Versioned(new byte[0], after(s, s.get(element, process)), process);
                changes.add(s.write(element, process, version, now));
            }
        }
        publish(changes);
        return add != present;
    }
}

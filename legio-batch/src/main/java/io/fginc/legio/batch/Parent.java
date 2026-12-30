package io.fginc.legio.batch;

import io.fginc.legio.JobReceipt;
import io.fginc.legio.MemberContext;
import io.fginc.legio.batch.internal.CodeLoader;
import io.fginc.legio.batch.internal.ParentAccess;
import io.fginc.legio.batch.protocol.ParentBatches;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.TreeSet;
import java.util.concurrent.Callable;
import java.util.function.UnaryOperator;
import java.util.regex.Pattern;

/// The durable batches of one parent.
///
/// @param owner what the decisions name instead of a member, see [#owner]
/// @param packages packages of Legio the code sees besides those of every batch
/// @param only name of the registration under which it writes, or null for any
record Parent(DurableBatches batches, String owner, List<String> packages, String only) implements ParentBatches {
    static final ParentAccess ACCESS = new ParentAccess() {
        @Override
        public ParentBatches of(DurableBatches batches, String parent, List<String> packages) {
            return new Parent(batches, owner(parent), List.copyOf(new TreeSet<>(packages)), null);
        }

        @Override
        public List<String> parents(DurableBatches batches) {
            return batches.store().parents();
        }

        @Override
        public <T> T confirmed(Callable<T> action) throws Exception {
            return Blobs.confirmedCall(action);
        }
    };

    /// Kind of the objects defining a parent.
    static final String DEFINITION = "definition";

    /// No member can take such a name: the slash is refused in a `nodeId`.
    private static final String PREFIX = "parent/";

    private static final Pattern NAME = Pattern.compile("[A-Za-z0-9._-]{1,200}");

    Parent {
        // Checks the packages, before anything is submitted.
        new CodeLoader(Map.of(), packages);
    }

    /// {@return the holder of the rights of a parent, never the identifier of a member}
    static String owner(String parent) {
        if (!NAME.matcher(parent).matches()) throw new IllegalArgumentException("Invalid parent name: " + parent);
        return PREFIX + parent;
    }

    static boolean owns(String submitter) {
        return submitter.startsWith(PREFIX);
    }

    private String parent() {
        return owner.substring(PREFIX.length());
    }

    /// Names of two parents never meet, since a parent has no slash in its own.
    private String snapshot(String name) {
        if (name.isBlank()) throw new IllegalArgumentException("Empty snapshot name");
        return owner + "/" + name;
    }

    @Override
    public ClassLoader loader(FrozenCode code) {
        return batches.loader(code, packages);
    }

    @Override
    public MemberContext.Formats formats(ClassLoader classes) {
        return batches.formats((CodeLoader) classes);
    }

    @Override
    public void keep(Collection<FrozenCode> codes, Collection<Snapshot> snapshots) {
        var keys = new TreeSet<String>();
        for (var code : codes) keys.add(Plan.CODE + "/" + code.digest());
        for (var snapshot : snapshots) keys.add(ObjectStore.key(snapshot.name()));
        var store = batches.store();
        store.keep(parent(), keys, true);
        for (var code : codes) store.touch(Plan.CODE, code.digest());
        for (var snapshot : snapshots) store.touch(snapshot);
    }

    @Override
    public void release() {
        batches.store().release(parent());
    }

    // --- registration

    @Override
    public ParentBatches under(String registration) {
        return new Parent(batches, owner, packages, Objects.requireNonNull(registration));
    }

    @Override
    public Registration registration() {
        return seen(batches.store().registration(parent()));
    }

    private static Registration seen(ObjectStore.Registration known) {
        if (known == null) return null;
        var definitions = known.keys().stream()
                .filter(key -> key.startsWith(DEFINITION + "/"))
                .map(key -> key.substring(DEFINITION.length() + 1))
                .toList();
        return new Registration(known.name(), known.turn(), definitions);
    }

    @Override
    public boolean lasts() {
        var known = batches.store().registration(parent());
        return known != null
                && known.turn() != ObjectStore.Registration.OVER
                && (only == null || known.name().equals(only));
    }

    @Override
    public Registration end() throws InterruptedException {
        return seen(Blobs.soonConfirmed(() -> batches.store().ending(parent())));
    }

    @Override
    public Registration ended(Registration asked) throws InterruptedException {
        return decide(asked, true);
    }

    @Override
    public void reopen(Registration asked) throws InterruptedException {
        decide(asked, false);
    }

    private Registration decide(Registration asked, boolean forget) throws InterruptedException {
        var known = new ObjectStore.Registration(asked.name(), asked.turn(), new TreeSet<>());
        return seen(Blobs.soonConfirmed(() -> batches.store().decide(parent(), known, forget)));
    }

    @Override
    public void erase(String id) throws InterruptedException {
        try {
            batches.catalog().erase(id, owner);
        } catch (SecurityException foreign) {
            // Its identifier was taken: this parent never had this batch.
        }
        Blobs.soonConfirmed(() -> {
            batches.store().erase(id, number -> rows(id, number), output(id));
            return null;
        });
    }

    @Override
    public void forgotten(Registration ended) throws InterruptedException {
        var store = batches.store();
        Blobs.soonConfirmed(() -> {
            var known = store.registration(parent());
            if (known == null || !known.name().equals(ended.name())) return null;
            var own = new TreeSet<>(known.keys());
            own.removeIf(key -> !key.startsWith(DEFINITION + "/") && !key.startsWith(ObjectStore.key(owner + "/")));
            try {
                store.delete(own, () -> batches.catalog().used(ended.name()));
            } catch (MissingArtifactException unknown) {
                // What another batch needs cannot be read: the next cleaning decides.
            }
            store.forget(parent(), ended.name());
            return null;
        });
    }

    /// Call it after each write. Whoever forgets the registration ends it before erasing: one of the two sees
    /// the other, so nothing written late stays.
    private void requireLasting(Undo undo) throws InterruptedException {
        if (only == null || Blobs.soonConfirmed(this::lasts)) return;
        undo.run();
        throw new IllegalStateException("'" + parent() + "' was forgotten");
    }

    private interface Undo {
        void run() throws InterruptedException;
    }

    @Override
    public String define(byte[] definition) throws InterruptedException {
        return batches.define(parent(), definition);
    }

    @Override
    public byte[] definition(String digest) {
        return batches.store().get(DEFINITION, digest);
    }

    @Override
    public Snapshot publish(String name, String map, long entries) throws InterruptedException {
        return publish(name, map, entries, bytes -> bytes);
    }

    private Snapshot publish(String name, String map, long entries, UnaryOperator<byte[]> values)
            throws InterruptedException {
        String snapshot = snapshot(name);
        var key = Set.of(ObjectStore.key(snapshot));
        var published =
                batches.publish(snapshot, map, entries, () -> batches.store().keep(parent(), key, false), values);
        requireLasting(() -> batches.store().delete(key, Set::of));
        return published;
    }

    @Override
    public Snapshot publishValues(String name, String id) throws InterruptedException {
        var known = published(name);
        // Nothing to read then: the batch may already be forgotten, and its output map gone.
        if (known != null) return publish(name, known.map(), known.entries());
        var plan = batches.catalog().plan(id, owner);
        if (plan == null) throw new IllegalArgumentException("Unknown batch " + id);
        var rows = child(id).output();
        return publish(name, rows.name(), rows.entries(), batches.values(plan));
    }

    @Override
    public Snapshot published(String name) {
        var header = batches.store().header(snapshot(name));
        return header == null ? null : header.snapshot();
    }

    @Override
    public String rows(Snapshot snapshot) {
        return batches.store().whole(snapshot);
    }

    @Override
    public long attempt(String id) throws InterruptedException {
        long number = Blobs.soonConfirmed(() -> batches.store().attempt(id));
        requireLasting(() -> erase(id));
        return number;
    }

    @Override
    public long attempts(String id) {
        return batches.store().attempts(id);
    }

    @Override
    public String rows(String id, long attempt) {
        return output(id) + "/" + attempt;
    }

    @Override
    public void expose(Snapshot snapshot, String id, UnaryOperator<byte[]> keys) throws InterruptedException {
        Blobs.soonConfirmed(() -> {
            batches.store().expose(snapshot, output(id), keys);
            return null;
        });
        requireLasting(() -> erase(id));
    }

    @Override
    public void discard(String id, long attempt) {
        for (long number = 1; number <= attempt; number++) batches.store().clear(rows(id, number));
    }

    @Override
    public JobReceipt submit(String id, DurableBatch<?> batch) throws InterruptedException {
        return submit(id, batch, null);
    }

    @Override
    public JobReceipt submit(String id, DurableBatch<?> batch, Map<String, Snapshot> sources)
            throws InterruptedException {
        var receipt = batches.submit(id, batch, owner, sources, packages);
        requireLasting(() -> erase(id));
        return receipt;
    }

    @Override
    public String output(String id) {
        return batches.output(id);
    }

    @Override
    public Batch.Failure<?> failure(String id) {
        var plan = batches.catalog().plan(id, owner);
        return plan == null ? null : batches.failure(id, plan, batches.catalog().root(id, owner));
    }

    @Override
    public void resume(String id) {
        batches.catalog().recover(id);
    }

    @Override
    public Child child(String id) {
        return batches.catalog().child(id, owner);
    }

    @Override
    public boolean cancel(String id) throws InterruptedException {
        boolean cancelled = batches.catalog().cancel(id, owner);
        requireLasting(() -> erase(id));
        return cancelled;
    }

    @Override
    public boolean forget(String id) {
        return batches.catalog().forget(id, owner);
    }
}

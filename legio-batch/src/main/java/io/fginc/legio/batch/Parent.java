package io.fginc.legio.batch;

import io.fginc.legio.JobReceipt;
import io.fginc.legio.MemberContext;
import io.fginc.legio.batch.internal.CodeLoader;
import io.fginc.legio.batch.internal.ParentAccess;
import io.fginc.legio.batch.protocol.ParentBatches;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;
import java.util.concurrent.Callable;
import java.util.function.UnaryOperator;
import java.util.regex.Pattern;

/// The durable batches of one parent.
///
/// @param owner what the decisions name instead of a member, see [#owner]
/// @param packages packages of Legio the code sees besides those of every batch
record Parent(DurableBatches batches, String owner, List<String> packages) implements ParentBatches {
    static final ParentAccess ACCESS = new ParentAccess() {
        @Override
        public ParentBatches of(DurableBatches batches, String parent, List<String> packages) {
            return new Parent(batches, owner(parent), List.copyOf(new TreeSet<>(packages)));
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
        return batches.publish(snapshot, map, entries, () -> batches.store().keep(parent(), key, false), values);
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
        return Blobs.soonConfirmed(() -> batches.store().attempt(id));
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
    }

    @Override
    public void discard(String id, long attempt) {
        for (long number = 1; number <= attempt; number++) batches.store().clear(rows(id, number));
    }

    @Override
    public JobReceipt submit(String id, DurableBatch<?> batch) throws InterruptedException {
        return batches.submit(id, batch, owner, null, packages);
    }

    @Override
    public JobReceipt submit(String id, DurableBatch<?> batch, Map<String, Snapshot> sources)
            throws InterruptedException {
        return batches.submit(id, batch, owner, sources, packages);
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
    public void resume() {
        batches.resume();
    }

    @Override
    public Child child(String id) {
        return batches.catalog().child(id, owner);
    }

    @Override
    public boolean cancel(String id) {
        return batches.catalog().cancel(id, owner);
    }

    @Override
    public boolean forget(String id) {
        return batches.catalog().forget(id, owner);
    }
}

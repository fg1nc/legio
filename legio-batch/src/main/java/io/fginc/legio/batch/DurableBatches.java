package io.fginc.legio.batch;

import io.fginc.legio.ClusterJobs;
import io.fginc.legio.JobReceipt;
import io.fginc.legio.JobRefusedException;
import io.fginc.legio.JobRefusedException.Reason;
import io.fginc.legio.LegioNode;
import io.fginc.legio.MemberContext;
import io.fginc.legio.api.Consistency;
import io.fginc.legio.api.LegioException;
import io.fginc.legio.api.UnknownOutcomeException;
import io.fginc.legio.batch.internal.BatchProvider;
import io.fginc.legio.batch.internal.CodeLoader;
import io.fginc.legio.batch.internal.ParentAccess;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.function.UnaryOperator;
import java.util.zip.ZipInputStream;

/// Freezes the code and the inputs of a batch, then accepts it with a receipt that the stop of the
/// whole cluster does not erase.
///
/// ```java
/// var batches = DurableBatches.on(node, "risk-objects");
/// var code = batches.freezeCode(Path.of("alm-v7.jar"), Path.of("rates-2.3.jar"));
/// var positions = batches.freeze("positions/2026-12-24", "positions");
/// var receipt = batches.submit("close-2026-12-24",
///         new DurableBatch<>(0, 100_000, new Scenario(42L), code, credits, "risk-results").reading(positions));
/// ```
///
/// Every member that computes enables [Batch#COORDINATION]. Data members and fixed voters keep the maps
/// `risk-objects*` and `risk-results` on disk with
/// [persistenceSync(ALWAYS)][io.fginc.legio.LegioConfig.Builder#persistenceSync], and declare their machine
/// in their [topology][io.fginc.legio.LegioConfig.Builder#topology], a different one for each voter. A
/// cluster that does not is refused.
///
/// A batch starts and ends with the same Legio version and major Java version. Finish it before an upgrade.
public final class DurableBatches {
    static {
        ParentAccess.serve(Parent.ACCESS);
    }

    private static final int MAX_BYTES = 64 * 1024 * 1024;
    private static final int MAX_FILES = 20_000;
    /// Last segments searched for a failed index.
    private static final int FAILURE_SEGMENTS = 100;

    private final LegioNode node;
    private final MemberContext local;
    private final String objects;
    private final ObjectStore store;
    private final Catalog catalog;

    private DurableBatches(LegioNode node, String objects) {
        this.node = node;
        this.objects = objects;
        local = MemberContext.of(node);
        store = new ObjectStore(node, objects);
        if (local.engine(BatchProvider.class) == null) {
            throw new IllegalStateException("Batch.COORDINATION is not enabled on this member");
        }
        catalog = new Catalog(node, objects, store);
    }

    /// @param node member with [Batch#COORDINATION] and the compute service enabled
    /// @param objects prefix of the maps keeping frozen objects, dedicated to durable batches. Make every map
    ///     starting with it persistent
    public static DurableBatches on(LegioNode node, String objects) {
        new ClusterJobs.MapOutput(objects, 1);
        return new DurableBatches(node, objects);
    }

    /// Keeps the classes and resources of an application and its dependencies, up to 64 MiB in all.
    /// Leave Legio out of the JARs. Multi-release variants are ignored.
    ///
    /// @throws IllegalArgumentException if two JARs hold different files under one path
    /// @throws LegioException if the cluster cannot keep them on disk
    public FrozenCode freezeCode(Path... jars) throws IOException, InterruptedException {
        var files = new TreeMap<String, byte[]>();
        long bytes = 0;
        for (Path jar : jars) bytes = read(Files.newInputStream(jar), jar.toString(), files, bytes);
        return freezeCode(files);
    }

    /// The same for JARs received from elsewhere. Each stream is read to its end and closed before the next.
    ///
    /// @throws IllegalArgumentException if two JARs hold different files under one path
    /// @throws LegioException if the cluster cannot keep them on disk
    public FrozenCode freezeCode(InputStream... jars) throws IOException, InterruptedException {
        var files = new TreeMap<String, byte[]>();
        long bytes = 0;
        for (int i = 0; i < jars.length; i++) bytes = read(jars[i], "JAR " + (i + 1), files, bytes);
        return freezeCode(files);
    }

    /// Adds the files of one JAR and returns the size of all those read so far.
    private static long read(InputStream jar, String origin, TreeMap<String, byte[]> files, long bytes)
            throws IOException {
        try (var zip = new ZipInputStream(jar)) {
            for (var entry = zip.getNextEntry(); entry != null; entry = zip.getNextEntry()) {
                String name = entry.getName();
                boolean service = name.startsWith("META-INF/services/");
                if (entry.isDirectory() || name.equals("module-info.class") || name.startsWith("META-INF/") && !service)
                    continue;
                byte[] content = zip.readNBytes((int) (MAX_BYTES - bytes) + 1);
                bytes += content.length;
                if (bytes > MAX_BYTES) throw new IllegalArgumentException("The JARs exceed 64 MiB expanded");
                byte[] known = files.put(name, content);
                if (known != null && service) files.put(name, join(known, content));
                else if (known != null && !Arrays.equals(known, content))
                    throw new IllegalArgumentException("Two versions of " + name + ", the second in " + origin);
                if (files.size() > MAX_FILES) throw new IllegalArgumentException("Too many files in the JARs");
            }
        }
        return bytes;
    }

    private FrozenCode freezeCode(TreeMap<String, byte[]> files) throws InterruptedException {
        boolean classes = false;
        for (String name : files.keySet()) {
            if (!name.endsWith(".class")) continue;
            classes = true;
            if (CodeLoader.reserved(name.substring(0, name.length() - 6).replace('/', '.')))
                throw new IllegalArgumentException("The JARs define " + name + ", which the member provides");
        }
        if (!classes) throw new IllegalArgumentException("No class in the JARs");
        requireDurable(null, ObjectStore.maps(objects));
        byte[] encoded = ObjectStore.encodeFiles(files);
        return new FrozenCode(Blobs.soonConfirmed(() -> store.put(Plan.CODE, encoded)));
    }

    private static byte[] join(byte[] first, byte[] second) {
        var all = new ByteArrayOutputStream();
        all.writeBytes(first);
        all.write('\n');
        all.writeBytes(second);
        return all.toByteArray();
    }

    /// Copies a map under a name that will never designate other data. Any write to the map meanwhile
    /// refuses the copy, even one that sets the same value, so stop its writers first. Asking again with
    /// the same content returns the same snapshot.
    ///
    /// @param name application name and version, such as `positions/2026-12-24/v3`
    /// @param map map to copy
    /// @throws IllegalArgumentException if the map is empty, unknown or encrypted
    /// @throws IllegalStateException if the map changed during the copy, or the name holds other data
    /// @throws LegioException if the cluster cannot keep the copy on disk
    public Snapshot freeze(String name, String map) throws InterruptedException {
        if (name.isBlank()) throw new IllegalArgumentException("Empty snapshot name");
        if (keeps(map)) throw new IllegalArgumentException("'" + map + "' belongs to the frozen objects");
        new ClusterJobs.MapOutput(map, 1);
        requireDurable(null, ObjectStore.maps(objects));
        return Blobs.soonConfirmed(() -> store.freeze(name, map));
    }

    /// {@return whether a map keeps frozen objects: applications neither write nor freeze it}
    ///
    /// @param map name of a map
    public boolean keeps(String map) {
        return map.startsWith(objects);
    }

    /// Finds a snapshot made earlier.
    /// @throws MissingArtifactException if no snapshot has this name
    public Snapshot snapshot(String name) {
        var header = store.header(Objects.requireNonNull(name));
        if (header == null) {
            throw new MissingArtifactException("snapshot " + name, "is missing from map '" + objects + "'");
        }
        return header.snapshot();
    }

    /// Builds a computation that this member does not know, from the frozen code alone. Its class is a
    /// record: each parameter gives the text of the component of the same name, a `String`, `int`, `long`,
    /// `double`, `BigDecimal` or `boolean`. The record is the [DurableBatch.Function], or a
    /// [java.util.function.Supplier] of one when the computation keeps data in a `transient` field, which a
    /// record cannot have.
    ///
    /// @param className binary name of the record, such as `alm.Scenario`
    /// @throws IllegalArgumentException if the class is absent or not such a record, or if a parameter is
    ///     unknown, missing or unreadable
    /// @throws MissingArtifactException if the code is absent or altered
    public DurableBatch.Function<?> function(FrozenCode code, String className, Map<String, String> parameters) {
        return NamedFunction.create(loader(code), className, parameters);
    }

    private CodeLoader loader(FrozenCode code) {
        return loader(code, List.of());
    }

    CodeLoader loader(FrozenCode code, List<String> packages) {
        return new CodeLoader(ObjectStore.decodeFiles(store.get(Plan.CODE, code.digest())), packages);
    }

    /// Accepts a batch. Everything it needs is checked and on disk before the decision, and the decision
    /// is on the disk of a majority of the voters before the receipt. The same request gives the same
    /// receipt again. The job then follows [ClusterJobs]: status, result, cancellation, pages.
    ///
    /// When the batch stops on a [MissingArtifactException], restore the object, remove the job with
    /// [ClusterJobs#remove] and send the same request: it goes on after the last committed segment.
    ///
    /// @param id identifier chosen by the application, up to 200 characters
    /// @throws IllegalArgumentException if the function or a snapshot needs a class missing from the code
    /// @throws MissingArtifactException if the code or a snapshot is absent or altered
    /// @throws JobRefusedException `UNAVAILABLE` if a member would not keep the batch, `CONFLICT` if the
    ///     identifier has another definition
    /// @throws UnknownOutcomeException if the batch may have been accepted: send the same request again
    public JobReceipt submit(String id, DurableBatch<?> batch) throws InterruptedException {
        return submit(id, batch, null, null, List.of());
    }

    /// @param owner parent that owns the batch, as [Parent#owner] gives it, or null for this member
    /// @param sources snapshots by the name the parent gives them, or null to read those of the batch
    /// @param packages packages of Legio the code sees besides those of every batch
    JobReceipt submit(
            String id, DurableBatch<?> batch, String owner, Map<String, Snapshot> sources, List<String> packages)
            throws InterruptedException {
        if (id.isBlank() || id.length() > 200) throw new IllegalArgumentException("Expected 1 to 200 characters");
        boolean reserved = owner != null && batch.outputMap().equals(output(id));
        if (batch.outputMap().startsWith(objects) && !reserved) {
            throw new IllegalArgumentException("The output map belongs to the frozen objects");
        }
        var output = new ClusterJobs.MapOutput(batch.outputMap(), batch.toExclusive() - batch.fromInclusive());
        var maps = new ArrayList<>(ObjectStore.maps(objects));
        maps.add(output.name());
        if (owner == null) requireDurable(id, maps);
        else requireStillDurable(maps);

        byte[] function = MemberContext.encodeTask(batch.function());
        var loader = loader(batch.code(), packages);
        var plan = Plan.of(batch, function, formats(loader), sources, packages);
        try {
            plan.open(node, store).readSources();
        } catch (RuntimeException | InterruptedException failure) {
            throw failure;
        } catch (Exception | LinkageError failure) {
            throw new IllegalArgumentException("Cannot read the snapshots with the frozen code: " + failure, failure);
        }
        String digest = store.put(Plan.KIND, plan.encode());
        // From here on, the next cleaning keeps them long enough for the decision to name them.
        store.touch(Plan.CODE, batch.code().digest());
        for (var source : plan.sources().values()) store.touch(source);
        return catalog.accept(id, plan, digest, owner);
    }

    /// Registered types and codecs absent from the code cannot be frozen. Reading a snapshot that uses one
    /// fails.
    MemberContext.Formats formats(CodeLoader loader) {
        var all = local.formats();
        var types = new TreeMap<>(all.types());
        types.keySet().removeIf(type -> !loader.contains(type));
        var codecs = new TreeSet<>(all.codecs());
        codecs.removeIf(codec -> !loader.contains(codec));
        return new MemberContext.Formats(types, codecs, all.javaSerialization());
    }

    /// Puts back to work the accepted batches whose jobs disappeared when every process stopped, whatever
    /// their objects map. Members do it by themselves after a start and after each departure. Call it once a
    /// missing object is restored, so as not to wait for the next of these events.
    ///
    /// Paused batches come back paused. Cancelled, removed and finished ones do not come back. A batch that
    /// failed in this very cluster keeps its status until you remove it.
    ///
    /// @param node member with [Batch#COORDINATION] and the compute service enabled
    /// @throws LegioException if the voters or the maps do not answer yet: call again
    public static void resume(LegioNode node) {
        Catalog.resume(node);
    }

    /// Takes over the batches of a backup restored on machines that never knew them. Call it once
    /// [LegioNode#restoreMaps] returned, on a cluster whose members have the same names as before and whose
    /// output maps are part of the backup. Calling it again changes nothing.
    ///
    /// Stop the former cluster first: nothing prevents both from computing the same batch.
    ///
    /// @return batches put back to work, from their last segment in the backup
    /// @throws MissingArtifactException if the backup lacks an object of an unfinished batch
    public List<String> recover() throws InterruptedException {
        requireDurable(null, ObjectStore.maps(objects));
        return catalog.recover();
    }

    /// Deletes a finished, failed or cancelled batch: its job, its decision and its intermediate results.
    /// The output map stays, and belongs to the application. The next [#clean] deletes the code and the
    /// snapshots no other batch uses. The identifier can then serve again.
    ///
    /// @return false if the batch is unknown
    /// @throws IllegalStateException if the batch is not over
    /// @throws SecurityException if this member may not control the batch
    public boolean forget(String id) {
        return catalog.forget(id, local.self().uuid());
    }

    /// Deletes the code and the snapshots that no known batch or workflow uses and that nobody froze or
    /// submitted for a while. Batches may run meanwhile. The objects and the results of a batch stay until you
    /// [forget][#forget] it.
    ///
    /// @param unused at least one hour, and longer than your application waits between freezing and
    /// submitting
    /// @return what was deleted: its kind, then its name or SHA-256
    /// @throws MissingArtifactException if the needs of a batch are unknown. Nothing is deleted then
    public List<String> clean(Duration unused) {
        if (unused.compareTo(Duration.ofHours(1)) < 0) throw new IllegalArgumentException("Expected an hour or more");
        return catalog.clean(local.clock().millis() - unused.toMillis());
    }

    Catalog catalog() {
        return catalog;
    }

    /// The map kept for the rows of a batch of a parent.
    String output(String id) {
        return ObjectStore.outputs(objects) + id;
    }

    ObjectStore store() {
        return store;
    }

    /// As [#freeze], but the first copy published under this name wins: the others get its snapshot.
    ///
    /// @param map map to copy
    /// @param entries as in [ObjectStore#publish]
    /// @param keep what to do before the name can appear, repeated with the copy
    /// @param values as in [ObjectStore#publish]
    Snapshot publish(String name, String map, long entries, Runnable keep, UnaryOperator<byte[]> values)
            throws InterruptedException {
        if (map.startsWith(objects) && !map.startsWith(ObjectStore.outputs(objects))) {
            throw new IllegalArgumentException("'" + map + "' belongs to the frozen objects");
        }
        if (entries < 0) throw new IllegalArgumentException("Expected the number of entries of '" + map + "'");
        requireStillDurable(ObjectStore.mapsOfParent(objects));
        return Blobs.soonConfirmed(() -> {
            keep.run();
            return store.publish(name, map, entries, values);
        });
    }

    /// Turns the stored rows of a batch into their values, and its failures into null.
    UnaryOperator<byte[]> values(Plan plan) {
        var opened = plan.open(node, store);
        // The rows were written with the formats of a member, under the frozen classes.
        var written = local.serializer();
        return bytes -> {
            try {
                return opened.loader().run(() -> switch (written.fromBytes(bytes)) {
                    case Batch.Value<?> row -> opened.format().toBytes(row.value());
                    case Batch.Failure<?> failed -> null;
                    case null, default -> throw new IllegalStateException("The output map holds something else");
                });
            } catch (RuntimeException failure) {
                throw failure;
            } catch (Exception | LinkageError failure) {
                throw new IllegalStateException("Cannot read a row with the frozen code: " + failure, failure);
            }
        };
    }

    /// {@return one of the failures committed last, or null if the segments read hold none}
    Batch.Failure<?> failure(String id, Plan plan, Manifest root) {
        if (root == null || root.counts().failed() == 0) return null;
        var segments = new Blobs(
                local,
                node.<String, byte[]>memberMap(ObjectStore.pages(objects, id)).withConsistency(Consistency.QUORUM));
        var written = local.serializer();
        try {
            return plan.open(node, store).loader().run(() -> {
                String head = root.head();
                for (int i = 0; i < FAILURE_SEGMENTS && !head.isEmpty(); i++) {
                    var segment = Segment.decode(segments.get(Segment.KIND, head));
                    for (byte[] row : segment.rows()) {
                        if (written.fromBytes(row) instanceof Batch.Failure<?> failure) return failure;
                    }
                    head = segment.previous();
                }
                return null;
            });
        } catch (RuntimeException failure) {
            throw failure;
        } catch (Exception | LinkageError failure) {
            throw new IllegalStateException("Cannot read a row with the frozen code: " + failure, failure);
        }
    }

    /// Writes the definition of a parent, which then keeps it.
    /// @return its SHA-256
    String define(String parent, byte[] definition) throws InterruptedException {
        requireDurable(parent, ObjectStore.mapsOfParent(objects));
        return Blobs.soonConfirmed(() -> {
            String digest = store.put(Parent.DEFINITION, definition);
            store.keep(parent, Set.of(Parent.DEFINITION + "/" + digest), true);
            store.touch(Parent.DEFINITION, digest);
            return digest;
        });
    }

    /// For a parent, already accepted: it goes on without a voter or a machine that left, as a running batch
    /// does. The members present must still keep what they acknowledge.
    private void requireStillDurable(List<String> maps) throws InterruptedException {
        new DiskProfile(node, maps).requireKept();
    }

    /// Refuses a cluster where an acknowledged write could disappear with the processes.
    private void requireDurable(String id, List<String> maps) throws InterruptedException {
        var gaps = new DiskProfile(node, maps).gaps();
        if (gaps.isEmpty()) return;
        String reason = "this cluster would not keep a durable batch: " + String.join("; ", gaps);
        if (id == null) throw new LegioException(reason);
        throw new JobRefusedException(id, Reason.UNAVAILABLE, reason, null);
    }
}

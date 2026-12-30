package io.fginc.legio.batch.protocol;

import io.fginc.legio.ClusterJobs;
import io.fginc.legio.ClusterJobs.MapOutput;
import io.fginc.legio.JobReceipt;
import io.fginc.legio.LegioNode;
import io.fginc.legio.MemberContext;
import io.fginc.legio.batch.Batch;
import io.fginc.legio.batch.DurableBatch;
import io.fginc.legio.batch.DurableBatches;
import io.fginc.legio.batch.FrozenCode;
import io.fginc.legio.batch.Snapshot;
import io.fginc.legio.batch.internal.DiskAnswer;
import io.fginc.legio.batch.internal.ParentAccess;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.concurrent.Callable;
import java.util.function.UnaryOperator;

/// The durable batches of one parent, for the module that chains them. Not an API for applications.
///
/// The batches belong to the name of the parent, not to a member. Any member that takes the parent over
/// builds this object again with the same name, then follows, cancels and forgets the same batches. The
/// parent decides which member does so: nothing here chooses between two members that act at once, but each
/// call can be repeated, and a late one cannot undo a cancellation nor replace what is published.
///
/// ```java
/// var parent = ParentBatches.on(node, "risk-objects", "close-2026-12-24", "io.fginc.legio.workflow");
/// parent.keep(List.of(code), List.of(positions));
/// parent.submit("close-2026-12-24.losses", batch);
/// // Later, maybe on another member
/// var losses = parent.child("close-2026-12-24.losses");
/// if (losses.state() == ClusterJobs.State.SUCCEEDED && losses.failed() <= tolerated) {
///     var published = parent.publishValues("losses", losses.id());
/// }
/// ```
public interface ParentBatches {
    /// @param node member with [io.fginc.legio.batch.Batch#COORDINATION] and the compute service enabled
    /// @param objects prefix of the maps keeping frozen objects, as in [DurableBatches#on]
    /// @param parent name of the parent, unique among the parents of `objects`: 1 to 200 ASCII letters,
    ///     digits, dots, underscores or hyphens
    /// @param packages packages of Legio the frozen code of this parent sees, besides those every batch
    ///     sees. Each name stands for one package, without those below it. They are part of the definition of
    ///     a batch: give the same ones to find it again. Every member that computes must have them
    /// @throws IllegalArgumentException if a package is not one of Legio
    static ParentBatches on(LegioNode node, String objects, String parent, String... packages) {
        var batches = DurableBatches.on(node, objects);
        return ParentAccess.get().of(batches, parent, List.of(packages));
    }

    /// {@return the parents that keep something in `objects`} A parent no longer known to its module, for
    /// instance because a late member registered it again, is to be [released][#release].
    static List<String> parents(LegioNode node, String objects) {
        var batches = DurableBatches.on(node, objects);
        return ParentAccess.get().parents(batches);
    }

    /// {@return Legio version and major Java version of this member} A parent computes with one pair from end to
    /// end, as its batches do.
    static String environment() {
        return DiskAnswer.running();
    }

    /// Classes and resources of this code, with the packages of this parent. Each call loads them again.
    /// @throws io.fginc.legio.batch.MissingArtifactException if the code is absent or altered
    /// @throws IllegalArgumentException if the code defines a class of one of the packages
    ClassLoader loader(FrozenCode code);

    /// The formats of the maps of this member, for the types this code holds. Another member reads and writes the
    /// same bytes with them and the same classes, see [MemberContext#serializer].
    ///
    /// @param classes loader given by [#loader]
    MemberContext.Formats formats(ClassLoader classes);

    /// Calls again until the copies of the maps answer, for a task running on a member. Everything else that
    /// fails is thrown at once.
    static <T> T confirmed(Callable<T> action) throws Exception {
        return ParentAccess.get().confirmed(action);
    }

    // --- objects

    /// Registers this parent if it is not, and adds these objects to what [DurableBatches#clean] leaves in
    /// place until [#release]. Once it returns, no cleaning can delete them, even one already running.
    /// Batches keep what they use by themselves: name here what the parent needs before or between them.
    ///
    /// @throws io.fginc.legio.batch.MissingArtifactException if one is already gone. The parent stays
    ///     registered: restore the object and call again, or release
    void keep(Collection<FrozenCode> codes, Collection<Snapshot> snapshots);

    /// Stops keeping the objects, published ones included. The next [DurableBatches#clean] deletes those no
    /// batch uses and nobody else keeps. A late [#publish] is then refused. Safe to repeat.
    void release();

    // --- registration

    /// @param name differs each time the parent registers again. A backup keeps it
    /// @param turn counts the calls to [#end] and [#reopen], or is negative once [#ended] decided
    /// @param definitions SHA-256 given by [#define], for all the definitions kept
    record Registration(String name, long turn, List<String> definitions) {
        /// {@return whether someone asks to forget the parent, or is forgetting it}
        public boolean ending() {
            return (turn & 1) != 0;
        }

        /// {@return whether it is decided: every write for this registration is refused}
        public boolean over() {
            return turn < 0;
        }
    }

    /// {@return the registration of this parent, or null if it keeps nothing}
    Registration registration();

    /// The same parent, for a member that may be late. Once this registration is over, each of its writes is
    /// undone and refused with an [IllegalStateException]. Give it to whatever computes for the parent, and use
    /// the name of the registration in the identifiers and the published names, so that two registrations never
    /// write in the same place.
    ParentBatches under(String registration);

    /// Whether the registration is not over, the one given to [#under] if any. After writing somewhere else for
    /// this parent, ask, and undo the write on false.
    boolean lasts();

    /// Asks to forget this parent, without effect yet. Check then that nobody needs it, and call [#ended] or
    /// [#reopen]. Whoever starts to need it says so where you check, then calls [#reopen] if the registration
    /// is [ending][Registration#ending], and gives up unless it still [lasts][#lasts]: one of the two sees the
    /// other.
    ///
    /// @return the registration, already over if a former call stopped later, or null if there is none
    Registration end() throws InterruptedException;

    /// Decides to forget this parent: nothing is kept for it any more. Then [erase][#erase] each batch and
    /// computation of its definitions, and call [#forgotten]. After a stop, start again from [#end], on any
    /// member.
    ///
    /// @param asked given by [#end] before the check
    /// @return the registration, or null if someone called [#reopen] or [#forgotten] since: start again
    Registration ended(Registration asked) throws InterruptedException;

    /// Gives up what [#end] asked. Without effect once it is decided.
    void reopen(Registration asked) throws InterruptedException;

    /// Deletes a batch or another computation of this parent, stopped first if it runs, with its rows and its
    /// output. Safe to repeat, and without effect on an unknown one.
    void erase(String id) throws InterruptedException;

    /// Deletes the definitions and the published copies of a registration that is [over][#ended], then the
    /// registration. What a batch or another parent still uses stays until a cleaning. The parent can then
    /// register again.
    void forgotten(Registration ended) throws InterruptedException;

    /// Writes what defines this parent, which then keeps it as with [#keep]. The same bytes give the same
    /// object.
    ///
    /// @return SHA-256 of the bytes, to read them with [#definition]
    /// @throws io.fginc.legio.JobRefusedException `UNAVAILABLE` if a member would not keep them on disk
    /// @throws io.fginc.legio.api.LegioException if the copies do not answer: call again
    String define(byte[] definition) throws InterruptedException;

    /// {@return the bytes given to [#define], checked}
    /// @throws io.fginc.legio.batch.MissingArtifactException if they are absent or altered
    byte[] definition(String digest);

    /// Copies a map under a name of this parent. The first call that names its copy wins: any other one,
    /// from any member and any map, gets the same snapshot. This parent then keeps it.
    ///
    /// Functions read it as `sources.map(snapshot.map())`, a name that depends on neither the map copied nor
    /// the attempt. Nobody may write to the map meanwhile.
    ///
    /// @param name name chosen by the parent, unique for it, that says which definition produced the data
    /// @param map map to copy
    /// @param entries exact number of its entries. Zero publishes a snapshot without entries, which functions
    ///     read like another: check first that the map was meant to be empty, since an unknown one looks the same
    /// @throws IllegalStateException if the parent never called [#keep] or was released, or if nothing is
    ///     published yet and the map changed during the copy or has another number of entries
    /// @throws io.fginc.legio.api.LegioException if the cluster cannot keep the copy on disk
    Snapshot publish(String name, String map, long entries) throws InterruptedException;

    /// As [#publish(String, String, long)], for rows such as [Child#output()].
    default Snapshot publish(String name, MapOutput rows) throws InterruptedException {
        return publish(name, rows.name(), rows.entries());
    }

    /// As [#publish], for the values of a batch: each index that succeeded gives its value, read by functions
    /// as `sources.<Long, T>map(...)`, and each failed one has no entry. Compare [Child#failed()] with what the
    /// parent tolerates first: when every index failed, the snapshot has no entry. An index that computed null
    /// has one: `forEach` shows it, `get` returns null.
    ///
    /// @param batch identifier of a batch of this parent
    /// @throws IllegalArgumentException if nothing is published yet and the batch is unknown
    /// @throws IllegalStateException also if nothing is published yet and the batch has not succeeded
    /// @throws SecurityException if the batch does not belong to this parent
    Snapshot publishValues(String name, String batch) throws InterruptedException;

    /// {@return what [#publish] or [#publishValues] named, or null if nothing has this name yet}
    Snapshot published(String name);

    /// Name of the map holding a published copy, checked to have all its entries. Its keys and its values are the
    /// bytes the copied map stored, themselves stored as `byte[]`. Never write to it.
    ///
    /// @throws io.fginc.legio.batch.MissingArtifactException if the copy is absent, incomplete or altered
    String rows(Snapshot snapshot);

    // --- computations that are not batches

    /// Numbers a new attempt of a computation, from 1. No two calls get the same number, which stays known after
    /// the stop of every member.
    ///
    /// @param id identifier of the computation, among those of the batches of this parent
    long attempt(String id) throws InterruptedException;

    /// {@return attempts numbered so far, 0 for an unknown computation}
    long attempts(String id);

    /// Name of a map only this attempt writes to, with [MemberContext#storedMap], before [#publish] copies it. An
    /// attempt nobody follows any more can thus go on without effect.
    String rows(String id, long attempt);

    /// Writes a published copy in the map [#output] of a computation, where applications read it. Any member can
    /// do it again.
    ///
    /// @param keys gives the bytes of [io.fginc.legio.StoredKeys] for each key of the copy
    void expose(Snapshot snapshot, String id, UnaryOperator<byte[]> keys) throws InterruptedException;

    /// Empties the maps of the attempts up to this one.
    void discard(String id, long attempt);

    // --- batches

    /// As [DurableBatches#submit], for this parent. Members get no right from it, not even this one: grant
    /// some with [DurableBatch#readableBy] and [DurableBatch#controlledBy].
    ///
    /// The absence of a voter does not refuse it, since the parent has to go on: call [#define] first, which
    /// checks the whole cluster.
    ///
    /// A batch [cancelled][#cancel] stays so, even if it was cancelled before this call: the receipt is
    /// given and [#child] says `CANCELLED`. [Forget][#forget] it to start it again.
    ///
    /// @throws io.fginc.legio.JobRefusedException also `CONFLICT` when the identifier belongs to a member or
    ///     to another parent, even with the same definition
    JobReceipt submit(String id, DurableBatch<?> batch) throws InterruptedException;

    /// The same, reading these snapshots instead of [DurableBatch#sources]. The function opens each one as
    /// `sources.map(name)`, under the name given here: two names can designate the same snapshot, or two
    /// snapshots of one map.
    ///
    /// @param sources snapshots by the name the function uses
    JobReceipt submit(String id, DurableBatch<?> batch, Map<String, Snapshot> sources) throws InterruptedException;

    /// Name of a map for the rows of a batch of this parent, which nothing else uses. It starts with the
    /// prefix of the frozen objects, so it is as persistent as they are. Give it as [DurableBatch#outputMap].
    ///
    /// @param id identifier of the batch
    String output(String id);

    /// Gives a job back to a batch that lost its own, or that only a restored backup knows. Without effect on
    /// any other one.
    /// @throws io.fginc.legio.api.LegioException if the voters or the maps do not answer yet: call again
    void resume(String id);

    /// {@return the batch as the disk and its job show it, or null if it was never submitted} It stays
    /// readable after the stop of every member, until [#forget].
    /// @throws SecurityException if the batch does not belong to this parent
    Child child(String id);

    /// {@return one of the indices whose computation threw, among the last ones committed, or null if there is
    /// none or the batch is unknown} Call it while the batch runs or once it is over.
    /// @throws SecurityException if the batch does not belong to this parent
    Batch.Failure<?> failure(String id);

    /// Stops a batch for good. Works too while no job runs it, after the stop of every member or before it
    /// is submitted: it will not start. A batch that failed otherwise starts again after the stop of every
    /// member: cancel it too, for it to stay as it is.
    ///
    /// @return false if the batch succeeded or failed first
    /// @throws SecurityException if the batch does not belong to this parent
    boolean cancel(String id) throws InterruptedException;

    /// As [DurableBatches#forget], for this parent. What it published stays.
    boolean forget(String id);

    /// A batch of a parent.
    ///
    /// @param state `SUSPENDED` when paused, or when this side of a network cut may not run it. `WAITING`
    ///     also after the stop of every member, until the batch resumes by itself. `SUCCEEDED` says that
    ///     every index has a row, not that every index has a value
    /// @param error last error of the job, or null
    /// @param fromInclusive first index
    /// @param toExclusive upper bound, excluded
    /// @param saved indices whose result is committed on disk
    /// @param failed exact number of those whose computation threw. An index computed again after an
    ///     interruption counts once. The count only grows, and is final once `state` is `SUCCEEDED`: compare
    ///     it with the number of failures the parent tolerates, during the batch to stop it early
    /// @param attempts times a member started it, the first one included
    /// @param outputMap map receiving the rows
    record Child(
            String id,
            ClusterJobs.State state,
            String error,
            long fromInclusive,
            long toExclusive,
            long saved,
            long failed,
            long attempts,
            String outputMap) {
        /// The rows, one [io.fginc.legio.batch.Batch.Result] per index.
        /// @throws IllegalStateException if the batch has not succeeded
        public MapOutput output() {
            if (state != ClusterJobs.State.SUCCEEDED) {
                throw new IllegalStateException("Batch " + id + " has no complete output: " + state);
            }
            return new MapOutput(outputMap, toExclusive - fromInclusive);
        }
    }
}

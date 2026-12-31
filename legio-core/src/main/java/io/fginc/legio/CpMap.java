package io.fginc.legio;

import io.fginc.legio.api.LegioException;
import io.fginc.legio.api.UnknownOutcomeException;
import io.fginc.legio.spi.Serializer;
import java.util.Collection;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.function.Consumer;
import java.util.function.Function;

/**
 * A small map kept by Raft among the CP members, with transactions over several keys: every member
 * sees the same entries, every operation is linearizable, and an acknowledged write survives the
 * crash of any minority of CP members. Get it with {@link CpSubsystem#map(String)}.
 *
 * <p><b>When to use it.</b> For data that must never diverge and is small: account balances,
 * configuration, ownership records, sequences. Every CP member holds the whole map in memory and
 * every write goes through the Raft leader, so it is neither large nor fast: a write costs one Raft
 * commit (a round trip to a majority of the CP members, plus a forward to the leader from another
 * member), a read one leadership check (no log entry). For large or hot data, use a {@link LegioMap},
 * which stays available (AP) and spreads its entries over the cluster.
 *
 * <p><b>Values.</b> Keys and values are stored as bytes by the node's {@link Serializer}; keys are
 * equal when their bytes are, as in a {@link LegioMap}. Null keys and values are refused.
 *
 * <p><b>Writes without an answer.</b> {@link #put} and {@link #remove} bring back the value they
 * replace. {@link #set} and {@link #delete} do the same writes and bring back nothing: prefer them
 * when the previous value is of no use, above all when values are large.
 *
 * <p><b>One creator per key.</b> {@link #putIfAbsent} writes only an absent key, and the group decides
 * in the entry that writes: among several members, exactly one creates it. A losing caller gets the
 * value of the winner:
 *
 * <pre>{@code
 * CpMap<String, String> settings = legio.cp().map("settings");
 * String first = settings.putIfAbsent("closing-day", proposal);
 * String closingDay = first == null ? proposal : first; // the same on every member
 * settings.set("closing-day", correction);              // whatever it was
 * settings.delete("closing-day");                       // absent again: the next putIfAbsent creates it
 * }</pre>
 *
 * <p><b>Transactions.</b> {@link #transact} runs a function that reads and writes any keys, then
 * applies its writes atomically, provided no key it read changed meanwhile:
 *
 * <pre>{@code
 * CpMap<String, Long> accounts = legio.cp().map("accounts");
 * accounts.transact(tx -> {
 *     long a = tx.get("alice");
 *     tx.put("alice", a - 10);
 *     tx.put("bob", tx.get("bob") + 10);
 * });
 * }</pre>
 *
 * <p>They are optimistic. Each read fetches the key's value and version (the log index of its last
 * write); writes stay in the transaction. At the end, one command carries the versions read and the
 * writes; the group applies it whole if every version is unchanged, and refuses it whole otherwise.
 * A refused transaction runs again from the start, after a short random pause, up to {@value
 * #DEFAULT_ATTEMPTS} times (or as many as given), then fails with a {@link CpConflictException}.
 * Transactions are serializable: each acts as if it ran alone at the instant its command applied.
 *
 * <p>Pitfalls: the function may run several times, so it must have no other effect than its reads
 * and writes; an exception it throws aborts the transaction (nothing is applied) and propagates.
 * Its reads may come from different instants: if they disagree (an invariant seems broken), the
 * commit fails and the function runs again, so do not act on what it sees before it returns. A
 * transaction that only reads commits without a log entry. {@link Transaction#on} extends a
 * transaction to other CP maps: they all live in the same Raft group.
 *
 * <p><b>Failures.</b> A {@link LegioException} means no leader answered in time (fewer than a
 * majority of CP members reachable). Writes carry an id: one submitted again after a lost answer is
 * applied once, and gets its first answer. When that answer is lost for good, a write throws an {@link
 * UnknownOutcomeException}: it is applied once or not at all, so read the key before trying again.
 * A new call is a new write, with a new id: a {@code putIfAbsent} called again after this exception
 * may find the value the first call wrote. Give each caller a value of its own to recognize it.
 */
public abstract class CpMap<K, V> {

    /** How many times {@link #transact} runs a transaction that keeps conflicting before giving up. */
    public static final int DEFAULT_ATTEMPTS = 20;

    private final String name;

    protected CpMap(String name) {
        this.name = Objects.requireNonNull(name, "name");
    }

    /// {@return the name identifying this map in the CP subsystem}
    public String name() {
        return name;
    }

    /// The value of `key`, or null; a linearizable read.
    ///
    /// @param key key identifying the mapping
    /// @return the current value, or `null` if absent
    public abstract V get(K key);

    /// Whether `key` has a value; a linearizable read.
    ///
    /// @param key key identifying the mapping
    /// @return whether the key has a mapping
    public abstract boolean containsKey(K key);

    /// Sets `key` to `value`; returns the value it replaced, or null.
    ///
    /// @param key key identifying the mapping
    /// @param value value to associate with the key
    /// @return the previous value, or `null` for a new key
    public abstract V put(K key, V value);

    /// Sets `key` to `value` if it is absent, atomically; returns the value it has otherwise. The check
    /// and the write are one command of the group, so among concurrent calls exactly one gets null. A
    /// removed key is absent again. A present key keeps its value, and a transaction that read it does
    /// not conflict.
    ///
    /// @param key key identifying the mapping
    /// @param value value to associate with an absent key
    /// @return `null` if this call created the mapping, or the value that was already there
    /// @throws UnknownOutcomeException when the answer was lost: the key may hold `value`
    public abstract V putIfAbsent(K key, V value);

    /// Sets `key` to `value`, present or absent, without reading or bringing back the value it replaces.
    ///
    /// @param key key identifying the mapping
    /// @param value value to associate with the key
    /// @throws UnknownOutcomeException when the answer was lost: the key may hold `value`
    public abstract void set(K key, V value);

    /// Removes `key`; returns the value it had, or null.
    ///
    /// @param key key identifying the mapping
    /// @return the previous value, or `null` if absent
    public abstract V remove(K key);

    /// Removes `key` without reading or bringing back the value it had. Does nothing when it is absent.
    ///
    /// @param key key identifying the mapping
    /// @throws UnknownOutcomeException when the answer was lost: the key may be removed
    public abstract void delete(K key);

    /// Sets `key` to `value` if its value is `expected`, atomically. Values are compared by their
    /// serialized bytes.
    ///
    /// @param key key identifying the mapping
    /// @param expected the value the key must have, or null for a key that must be absent
    /// @param value    the new value, or null to remove the key
    /// @return whether the key had `expected` and now has `value`
    public abstract boolean compareAndSet(K key, V expected, V value);

    /// {@return the number of keys; a linearizable read}
    public abstract int size();

    /// {@return the keys, read linearizably at one instant, in the order of their serialized bytes} A
    /// copy: later writes do not change it. Costs the whole key set over the network.
    public abstract Set<K> keySet();

    /// Runs `body` as a transaction, again while it conflicts, up to {@value #DEFAULT_ATTEMPTS} times; see
    /// the class documentation.
    ///
    /// @param body transaction callback that must tolerate re-execution after a conflict
    /// @throws CpConflictException when every attempt conflicted
    public abstract void transact(Consumer<Transaction<K, V>> body);

    /// Runs `body` as a transaction, again while it conflicts, up to {@value #DEFAULT_ATTEMPTS} times;
    /// returns what the attempt that committed returned.
    ///
    /// @param <R> result type of the transaction callback
    /// @param body transaction callback that must tolerate re-execution after a conflict
    /// @return the callback result of the committed attempt
    /// @throws CpConflictException when every attempt conflicted
    public abstract <R> R transactAndGet(Function<Transaction<K, V>, R> body);

    /// Runs `body` as a transaction, again while it conflicts, up to `maxAttempts` times; returns what the
    /// attempt that committed returned.
    ///
    /// @param <R> result type of the transaction callback
    /// @param maxAttempts maximum number of attempts including the initial one
    /// @param body transaction callback that must tolerate re-execution after a conflict
    /// @return the callback result of the committed attempt
    /// @throws CpConflictException when every attempt conflicted
    public abstract <R> R transactAndGet(int maxAttempts, Function<Transaction<K, V>, R> body);

    @Override
    public String toString() {
        return "CpMap[" + name + "]";
    }
    /**
     * The reads and writes of one attempt of a transaction on one CP map; see {@link CpMap}. Reads
     * see the transaction's own writes. Use it only inside the transaction's function, on the
     * thread that runs it.
     */
    public abstract static class Transaction<K, V> {
        protected Transaction() {}

        /// The value of `key` for this transaction, or null; fetched once, then remembered.
        ///
        /// @param key key identifying the mapping
        /// @return the value visible to this transaction, or `null` if absent
        public abstract V get(K key);

        /// Whether `key` has a value for this transaction.
        ///
        /// @param key key identifying the mapping
        /// @return whether this transaction sees a mapping for the key
        public abstract boolean containsKey(K key);

        /// The values of `keys` for this transaction, absent keys left out; the keys not fetched yet are
        /// fetched together, in one read at one instant.
        ///
        /// @param keys keys to read together
        /// @return the mappings visible to this transaction, excluding absent keys
        public abstract Map<K, V> getAll(Collection<? extends K> keys);

        /// Sets `key` to `value` when the transaction commits.
        ///
        /// @param key key identifying the mapping
        /// @param value value to associate with the key
        public abstract void put(K key, V value);

        /// Removes `key` when the transaction commits.
        ///
        /// @param key key identifying the mapping
        public abstract void remove(K key);

        /// The same transaction on another CP map: reads and writes through the view are part of this
        /// transaction and commit, or not, with it.
        ///
        /// @param <K2> key type of the additional map
        /// @param <V2> value type of the additional map
        /// @param other map participating in the same transaction
        /// @return a view of the other map in this transaction
        public abstract <K2, V2> Transaction<K2, V2> on(CpMap<K2, V2> other);
    }
}

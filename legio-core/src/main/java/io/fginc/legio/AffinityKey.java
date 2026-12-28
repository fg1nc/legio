package io.fginc.legio;

/**
 * A map key that names another key to be placed with: every key whose {@link #affinityKey()} is
 * equal lands in the same partition, in every map, and so on the same primary and backups. Entry
 * processors, {@link ClusterExecutor#submitToKeyOwner} tasks and {@link LegioMap#executeOnKeys}
 * over related keys then stay on one member.
 *
 * <pre>{@code
 * record OrderKey(String orderId, String customerId) implements AffinityKey {
 *     public Object affinityKey() { return customerId; }
 * }
 * customers.put("C-7", customer);                  // partition of "C-7"
 * orders.put(new OrderKey("O-1", "C-7"), order);  // the same partition
 * orders.put(new OrderKey("O-2", "C-7"), order);  // the same partition
 * }</pre>
 *
 * <p><b>Rules.</b>
 *
 * <ul>
 *   <li>The affinity key is serialized like a map key and only its bytes count: it must be
 *       deterministic, and a plain key equal to it ({@code "C-7"} above) is in the same partition,
 *       unless the map encrypts its keys (below).
 *   <li>An affinity key that is itself an {@code AffinityKey} is followed: a key may name another
 *       {@code AffinityKey} and lands where that one lands (at most 16 steps).
 *   <li>{@code null}: no affinity, the key is placed by its own bytes.
 *   <li>Only the key passed to the map counts: an {@code AffinityKey} nested inside another key (in
 *       a list or a record) is an ordinary value.
 *   <li>Two keys are still equal only when their bytes are; the affinity only chooses the
 *       partition. Many keys with one affinity make one partition large: choose an affinity with
 *       many distinct values (a customer, not a country).
 * </ul>
 *
 * <p><b>Encrypted maps</b> ({@link MapConfig.Builder#encrypted}): when the map protects its keys,
 * the members store an HMAC of each key, specific to the map, and the affinity becomes an HMAC of
 * its own, with the same key in every map. Keys of encrypted maps that name equal affinities are
 * co-located with each other, in any map; a plain key of a key-protected map is not placed with
 * them. The members then see which entries share an affinity, never what it is. With keys in clear,
 * nothing changes.
 */
@FunctionalInterface
public interface AffinityKey {

    /// {@return the object whose partition this key goes to; {@code null} for none}
    Object affinityKey();
}

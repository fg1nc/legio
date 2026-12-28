package io.fginc.legio;

import java.util.List;

/**
 * How the partition copies are spread over the {@link Topology} of the data members.
 *
 * <p>Placement uses the topology only when every data member declares one ({@link #topologyAware()}):
 * otherwise the copies of each partition are the best ranked members, as without topology, and
 * {@link #undeclared()} names the members that declare none. A topology-aware placement puts the
 * copies of a partition on distinct hosts, then distinct racks and zones, as far as the members
 * allow; a partition whose copies still share a host, or a rack or zone while the members span
 * several, is <em>degraded</em> ({@link #degradedPartitions()}): there are fewer hosts, racks or
 * zones than {@code backupCount + 1} copies, so one failure of that level may take two copies. A
 * cluster in a single zone is not degraded for keeping every copy in it.
 *
 * @param topologyAware      true when every data member declares a topology and placement uses it
 * @param zones              distinct declared zones among the data members
 * @param racks              distinct declared racks among the data members
 * @param hosts              distinct hosts among the data members that declare a topology; a member
 *                           without a declared host counts as its own host
 * @param degradedPartitions partitions whose copies share a host, or a rack or zone among several; 0 unless
 *                           {@code topologyAware}
 * @param undeclared         data members without topology while others declare one: placement then
 *                           ignores the topology. Empty when nobody declares one
 */
public record PlacementInfo(
        boolean topologyAware, int zones, int racks, int hosts, int degradedPartitions, List<Member> undeclared) {

    /** No member declares a topology: placement is the rendezvous ranking alone. */
    public static final PlacementInfo NONE = new PlacementInfo(false, 0, 0, 0, 0, List.of());

    /// Records placement constraints and snapshots the members missing topology declarations.
    ///
    /// @param topologyAware true when every data member declares a topology and placement uses it
    /// @param zones distinct declared zones among the data members
    /// @param racks distinct declared racks among the data members
    /// @param hosts distinct hosts among the data members that declare a topology; a member without a
    ///     declared host counts as its own host
    /// @param degradedPartitions partitions whose copies share a host, or a rack or zone among several; 0
    ///     unless `topologyAware`
    /// @param undeclared data members without topology while others declare one: placement then ignores
    ///     the topology. Empty when nobody declares one
    public PlacementInfo {
        undeclared = List.copyOf(undeclared);
    }

    /// {@return whether the topology does not protect every partition: some data members declare none, or
    /// some partitions have two copies on one host, rack or zone}
    public boolean degraded() {
        return degradedPartitions > 0 || !undeclared.isEmpty();
    }
}

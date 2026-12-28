package io.fginc.legio;

import io.fginc.legio.api.LegioException;

/** What a {@link Mandatum} sees of the member that runs it. */
public interface TaskContext {

    /// {@return the Legio node running the task}
    LegioNode legio();

    /// {@return the member running the task}
    Member member();

    /// The map with this name, as on [LegioNode#memberMap(String)]. Keys this member is primary for are read
    /// and written here, without a network call: a task sent with [ClusterExecutor#submitToKeyOwner] reads
    /// its key locally.
    ///
    /// @param <K> key type of the input map
    /// @param <V> value type of the input map
    /// @param name cluster-wide name of the distributed map
    /// @return a handle to the named map on the executing member
    /// @throws LegioException when the map is {@linkplain MapConfig.Builder#encrypted encrypted}:
    ///                        tasks never read encrypted maps
    <K, V> LegioMap<K, V> map(String name);
}

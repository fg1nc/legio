package io.fginc.legio.collections.api;

import io.fginc.legio.ClusterInfo;
import io.fginc.legio.collections.BufferCommands;

/// Number of materialized queues and topics in a cluster snapshot.
/// Unused handles do not allocate storage. Subscriber cursors do not count as topics.
public record CollectionCounts(long queues, long topics) {
    /// Count each structure once using only the supplied cluster view.
    public static CollectionCounts from(ClusterInfo info) {
        String prefix = BufferCommands.SERVICE.dataPrefix();
        long queues = 0;
        long topics = 0;
        for (var map : info.maps()) {
            if (map.name().equals(prefix + BufferCommands.QUEUES) || map.name().equals(DurableQueue.STORAGE))
                queues += map.entries();
            if (map.name().equals(prefix + BufferCommands.TOPICS)) topics = map.entries();
        }
        return new CollectionCounts(queues, topics);
    }
}

package io.fginc.legio.archfixture;

import io.fginc.legio.archfixture.internal.partition.PartitionTable;
import java.util.List;
import java.util.Map;

/** The api: may use node and the data entry points, but not partition, nor data beyond Maps. */
public final class Legio {
    static int instances;
    final io.fginc.legio.archfixture.internal.node.Node node = null;
    final io.fginc.legio.archfixture.internal.data.Maps maps = null;
    final io.fginc.legio.archfixture.internal.data.Replica replica = null;

    public io.fginc.legio.archfixture.internal.partition.PartitionTable table() {
        return null;
    }

    public List<PartitionTable[]> tables;

    public Map<String, List<? extends PartitionTable>> index() {
        return null;
    }

    protected void replace(List<? super PartitionTable> values) {}

    private List<PartitionTable> privateTables() {
        return null;
    }

    public List<String> names() {
        return List.of();
    }
}

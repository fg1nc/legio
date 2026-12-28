package io.fginc.legio.console;

import io.fginc.legio.ClusterInfo;

/** The embedded startup message uses the local view. */
final class ClusterCommands {
    private ClusterCommands() {}
    /**
     * {@code Legio node <member> in cluster '<name>', <n> members (<d> data), redundancy <state>}: what
     * the console says at start; {@code info} gives the whole table.
     */
    static String summary(ClusterInfo info, ConsoleOutput out) {
        int members = info.members().size();
        return "Legio node " + out.name(info.localMember()) + " in cluster '" + info.clusterName() + "', " + members
                + (members == 1 ? " member" : " members") + " ("
                + info.dataMembers().size() + " data), redundancy "
                + info.redundancy()
                + (info.partitionsAtRisk() > 0 ? " (" + info.partitionsAtRisk() + " partitions at risk)" : "")
                + (info.blocksAtRisk() > 0 ? " (" + info.blocksAtRisk() + " file blocks at risk)" : "");
    }
}

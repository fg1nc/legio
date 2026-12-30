package io.fginc.legio.raft;

import io.fginc.legio.api.LegioException;
import io.fginc.legio.engine.Consensus;
import java.io.IOException;

/// Opens persistent or volatile Raft state before the member joins the cluster.
public final class RaftProvider implements Consensus.Provider {
    @Override
    public Consensus open(Consensus.Context context) {
        RaftStore store;
        try {
            store = context.directory() == null
                    ? RaftStore.memory(context.newId().get())
                    : RaftStore.open(context.disk(), context.directory(), context.newId());
        } catch (IOException e) {
            throw new LegioException(
                    "Cannot keep the Raft log of the CP groups in " + context.directory() + ": " + e.getMessage(), e);
        }
        var service = new RaftService(
                context.count(),
                RaftSettings.of(context.snapshotEntries(), context.operationTimeout()),
                context.self(),
                context.membership(),
                context.network(),
                context.scheduler(),
                context.clock(),
                context.random(),
                store,
                context.voters(),
                context.newId());
        service.registerHandlers();
        service.group(MetadataMachine.GROUP, MetadataMachine::new);
        service.announce();
        return service;
    }
}

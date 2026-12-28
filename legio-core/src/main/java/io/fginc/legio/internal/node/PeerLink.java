package io.fginc.legio.internal.node;

import io.fginc.legio.ClusterState;
import io.fginc.legio.Member;
import io.fginc.legio.api.LegioException;
import io.fginc.legio.engine.PeerReplication;
import io.fginc.legio.internal.net.*;
import io.fginc.legio.spi.Message;
import io.fginc.legio.spi.MessageType;
import java.io.DataOutput;
import java.io.IOException;
import java.util.List;
import java.util.concurrent.CompletableFuture;

/// Carries opaque peer updates and summaries. No handler or timer on a storage-only node.
record PeerLink(Node node) implements PeerReplication.Channel {
    private record Changes(byte[] body) implements Message {
        static final MessageType<Changes> TYPE =
                new MessageType<>(58, Changes.class, in -> new Changes(Wire.readBytes(in)));

        @Override
        public void write(DataOutput out) throws IOException {
            Wire.writeBytes(out, body);
        }
    }

    private record Summary(byte[] body) implements Message {
        static final MessageType<Summary> TYPE =
                new MessageType<>(179, Summary.class, in -> new Summary(Wire.readBytes(in)));

        @Override
        public void write(DataOutput out) throws IOException {
            Wire.writeBytes(out, body);
        }
    }

    void register(PeerReplication provider) {
        node.messenger().register(Changes.TYPE, batch -> {
            requireWritable();
            provider.receive(batch.body);
            return null;
        });
        node.messenger().register(Summary.TYPE, request -> new Summary(provider.compare(request.body)));
    }

    @Override
    public List<Member> peers() {
        var view = node.membership().view();
        return view.members().stream()
                .filter(m -> !m.equals(node.self()) && !view.maintenance().contains(m.uuid()))
                .toList();
    }

    @Override
    public boolean inMaintenance() {
        return node.membership().inMaintenance();
    }

    @Override
    public void requireWritable() {
        if (inMaintenance()) throw new LegioException("Member in maintenance");
        if (node.clusterState() == ClusterState.PASSIVE) throw new LegioException("Cluster is passive");
    }

    @Override
    public int maxItemBytes() {
        return node.messenger().maxItemBytes();
    }

    @Override
    public void repeat(Runnable sync) {
        node.scheduler().repeat(node.config().syncInterval(), Node.guard(sync));
    }

    @Override
    public void send(Member peer, byte[] changes) {
        node.messenger().send(peer.address(), new Changes(changes));
    }

    @Override
    public void confirm(Member peer, byte[] changes) throws IOException {
        if (!(node.messenger().call(peer.address(), new Changes(changes)) instanceof Ack))
            throw new IOException("Replication refused by " + peer.uuid());
    }

    @Override
    public CompletableFuture<byte[]> request(Member peer, byte[] summary) {
        return node.messenger().request(peer.address(), new Summary(summary)).thenApply(answer -> {
            if (answer instanceof Summary result) return result.body;
            throw new LegioException("Unexpected replication response");
        });
    }
}

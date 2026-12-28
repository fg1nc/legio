package io.fginc.legio.engine;

import io.fginc.legio.Member;
import java.io.IOException;
import java.util.List;
import java.util.concurrent.CompletableFuture;

/// Optional peer-to-peer state. Partition backups are handled independently by the member.
public interface PeerReplication {
    /// The transport owns framing, timeouts and the choice of peers outside maintenance.
    interface Channel {
        List<Member> peers();

        boolean inMaintenance();

        void requireWritable();

        int maxItemBytes();

        void repeat(Runnable sync);

        void send(Member peer, byte[] changes);

        void confirm(Member peer, byte[] changes) throws IOException;

        CompletableFuture<byte[]> request(Member peer, byte[] summary);
    }

    void receive(byte[] changes);

    byte[] compare(byte[] summary);

    void confirmCopies() throws IOException;

    void leaving();

    void stop();
}

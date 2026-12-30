package io.fginc.legio.raft;

import io.fginc.legio.Member;
import io.fginc.legio.engine.Fields;
import java.io.DataInput;
import java.io.DataOutput;
import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;

/**
 * A voting member of a Raft group: the Raft id of its storage, and the member that held it when
 * it joined the group. Its address may have changed since, and its uuid too when the member keeps
 * its Raft state but not its identity: compare peers by {@link #id}, and see {@link
 * RaftService#current} for the member that holds it now.
 *
 * <p>Two processes of the same member with different Raft ids are different peers: a member that
 * keeps its Raft state in memory and restarts comes back with a new id and an empty log, so it
 * cannot vote twice in a term it forgot.
 *
 * @param id     the Raft id
 * @param member the member, as it was known when it became a peer
 */
public record Peer(String id, Member member) {

    public Peer {
        Objects.requireNonNull(id, "id");
        Objects.requireNonNull(member, "member");
    }

    static void write(DataOutput out, Peer peer) throws IOException {
        out.writeUTF(peer.id);
        Fields.writeMember(out, peer.member);
    }

    static Peer read(DataInput in) throws IOException {
        String id = in.readUTF();
        Member member = Fields.readMember(in);
        if (member == null) {
            throw new IOException("peer " + id + " without member");
        }
        return new Peer(id, member);
    }

    static void writeAll(DataOutput out, List<Peer> peers) throws IOException {
        out.writeInt(peers.size());
        for (Peer p : peers) {
            write(out, p);
        }
    }

    static List<Peer> readAll(DataInput in) throws IOException {
        int n = in.readInt();
        if (n < 0 || n > 1_000) {
            throw new IOException("malformed peer list of " + n);
        }
        List<Peer> peers = new ArrayList<>(n);
        for (int i = 0; i < n; i++) {
            peers.add(read(in));
        }
        return List.copyOf(peers);
    }

    @Override
    public String toString() {
        return member.host() + ":" + member.port() + "/" + id.substring(0, Math.min(8, id.length()));
    }
}

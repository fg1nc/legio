package io.fginc.legio.internal.node;

import io.fginc.legio.Member;
import io.fginc.legio.internal.cluster.MemberRecord;
import io.fginc.legio.internal.cluster.MemberState;
import io.fginc.legio.internal.cluster.MembershipListener;
import io.fginc.legio.internal.net.TcpTransport;
import java.util.List;

/**
 * Closes the TCP links of a member that leaves from the side that sends requests on them, see {@link
 * TcpTransport}. Register it last: the leaving member stops accepting links once its data is handed
 * over, and before the others hear that it left.
 */
final class DepartureLinks implements MembershipListener {

    private final TcpTransport transport;

    DepartureLinks(TcpTransport transport) {
        this.transport = transport;
    }

    @Override
    public void leaving(List<Member> remaining) {
        transport.stopAccepting();
    }

    @Override
    public void memberChanged(MemberRecord record) {
        if (record.state() == MemberState.LEFT) {
            // Closing a socket can wait: never under the membership lock.
            Thread.ofVirtual()
                    .name("legio-release-" + record.member())
                    .start(() -> transport.release(record.member().address()));
        }
    }
}

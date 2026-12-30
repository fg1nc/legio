package io.fginc.legio.raft;

import static io.fginc.legio.raft.RaftLogTest.A;
import static io.fginc.legio.raft.RaftLogTest.B;
import static io.fginc.legio.raft.RaftLogTest.C;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.fginc.legio.Member;
import io.fginc.legio.engine.Consensus;
import io.fginc.legio.engine.Consensus.Participant;
import io.fginc.legio.raft.RaftMessages.AppendRequest;
import io.fginc.legio.raft.RaftMessages.AppendResponse;
import io.fginc.legio.raft.RaftMessages.VoteRequest;
import io.fginc.legio.raft.RaftMessages.VoteResponse;
import io.fginc.legio.sim.Simulation;
import io.fginc.legio.spi.Address;
import io.fginc.legio.spi.Message;
import io.fginc.legio.spi.MessageType;
import java.io.IOException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Random;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.function.Function;
import org.junit.jupiter.api.Test;

/** The CP members a leader keeps, removes and adds; the other members of the group always agree with it. */
class RaftReviewTest {
    private static final Duration SEVERAL_REVIEWS = Duration.ofSeconds(20);

    // the same three disks, whose processes came back under other uuids and at other addresses
    private static final Member A2 = new Member("uuid-a2", "127.0.0.1", 5711, false);
    private static final Member B2 = new Member("uuid-b2", "127.0.0.1", 5712, false);
    private static final Member C2 = new Member("uuid-c2", "127.0.0.1", 5713, false);

    private final Simulation sim = Simulation.builder(1).build();
    private final List<Participant> participants = new ArrayList<>();
    private final Set<Address> asked = new HashSet<>();
    private final List<String> published = new ArrayList<>();

    @Test
    void membersBackOnTheirDisksUnderOtherUuidsStayTheSameCpMembers() throws IOException {
        participants.addAll(List.of(on(A, A2, 1), on(B, B2, 2), on(C, C2, 3)));
        RaftNode node = lead(List.of(A, B, C));
        assertEquals(List.of(A, B, C), node.peers());
        assertEquals(Set.of(B2.address(), C2.address()), asked, "asked where they are now");
        assertEquals(List.of(A2, B2, C2), node.members());
    }

    @Test
    void aMemberThatLeftIsReplacedByOneThatIsNotACpMemberYet() throws IOException {
        // this member too changed its uuid, and comes before D in the order of the candidates
        participants.addAll(List.of(on(A, A2, 1), on(B, B2, 2), on(RaftLogTest.D, RaftLogTest.D.member(), 3)));
        assertEquals(List.of("a", "b", "d"), ids(lead(List.of(A, B, C))));
    }

    @Test
    void aStorageListedTwiceGivesItsSecondPlaceToTheMissingMember() throws IOException {
        participants.addAll(List.of(on(A, A2, 1), on(B, B2, 2), on(C, C2, 3)));
        assertEquals(List.of("a", "b", "c"), ids(lead(List.of(A, new Peer(A.id(), A2), new Peer(B.id(), B2)))));
    }

    @Test
    void aMemberBackWithoutItsDiskIsANewCpMember() throws IOException {
        Peer blank = new Peer("blank", C.member());
        participants.addAll(List.of(on(A, A.member(), 1), on(B, B.member(), 2), on(blank, C.member(), 3)));
        assertEquals(List.of("a", "b", "blank"), ids(lead(List.of(A, B, C))));
    }

    @Test
    void aCpMemberPublishesItsRaftIdBeforeItJoins() throws IOException {
        participants.add(on(A, A2, 1));
        RaftStore store = RaftStore.memory(A.id());
        RaftService service = service(store);
        service.announce();
        assertEquals(List.of(), published, "no formation to name yet");

        store.saveBoot(new RaftStore.Boot("boot", List.of()));
        service.announce();
        assertEquals(List.of(), published, "joined the groups, without a copy of any");

        store.saveBoot(new RaftStore.Boot("boot", List.of(A, B, C)));
        service.announce();
        assertEquals(List.of("a b:boot"), published);
    }

    private static List<String> ids(RaftNode node) {
        return node.peers().stream().map(Peer::id).toList();
    }

    private static Participant on(Peer storage, Member now, long generation) {
        return new Participant(now, generation, true, storage.id(), "b:boot");
    }

    /** Runs the member that holds the storage of A, which leads the group of {@code peers}, for several reviews. */
    private RaftNode lead(List<Peer> peers) throws IOException {
        RaftStore store = RaftStore.memory(A.id());
        store.saveBoot(new RaftStore.Boot("boot", peers));
        RaftService service = service(store);
        RaftNode node = (RaftNode) service.group("group", RegistryMachine::new);
        service.start();
        sim.runFor(SEVERAL_REVIEWS);
        assertTrue(node.isLeader());
        service.stop();
        return node;
    }

    private RaftService service(RaftStore store) {
        return new RaftService(
                3,
                RaftSettings.of(100, Duration.ofSeconds(5)),
                participants.getFirst().member(),
                new View(),
                new Followers(),
                sim.scheduler().group("leader"),
                sim.scheduler().clock(),
                new Random(1),
                store);
    }

    private final class View implements Consensus.Membership {
        @Override
        public List<Participant> participants() {
            return List.copyOf(participants);
        }

        @Override
        public int dataMemberCount() {
            return participants.size();
        }

        @Override
        public List<Member> members() {
            return participants.stream().map(Participant::member).toList();
        }

        @Override
        public void publish(String storageId, String formation) {
            published.add(storageId + " " + formation);
        }
    }

    /** Grants every vote and accepts every entry. */
    private final class Followers implements Consensus.Network {
        @Override
        public int maxItemBytes() {
            return 1 << 20;
        }

        @Override
        public <T extends Message> void register(MessageType<T> type, Function<T, Message> handler) {}

        @Override
        public CompletableFuture<Message> request(Address to, Message message, Duration timeout) {
            asked.add(to);
            return CompletableFuture.completedFuture(
                    switch (message) {
                        case VoteRequest v -> new VoteResponse(v.term(), true);
                        case AppendRequest a ->
                            new AppendResponse(
                                    a.term(), true, a.prevIndex() + a.entries().size(), a.round());
                        default -> throw new IllegalArgumentException(message.toString());
                    });
        }
    }
}

package io.fginc.legio.examples.rostra;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.fginc.legio.LegioConfig;
import io.fginc.legio.LegioNode;
import io.fginc.legio.TestPorts;
import io.fginc.legio.examples.rostra.Forum.Message;
import io.fginc.legio.examples.rostra.Forum.User;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/// Exercise the same conversations through two independent HTTP session owners on real TCP members.
class ForumTest {
    private LegioNode first;
    private LegioNode second;
    private Forum a;
    private Forum b;
    private User alice;
    private User bob;

    @BeforeEach
    void start() throws InterruptedException {
        int[] ports = TestPorts.free(2);
        String cluster = "rostra-" + UUID.randomUUID();
        first = start(cluster, ports[0], ports[0]);
        second = start(cluster, ports[1], ports[0]);
        long deadline = System.nanoTime() + Duration.ofSeconds(30).toNanos();
        while (first.members().size() != 2 || second.members().size() != 2 || !first.isReady() || !second.isReady()) {
            assertTrue(System.nanoTime() < deadline, "the two members should converge");
            Thread.sleep(20);
        }
        a = new Forum(first);
        b = new Forum(second);
        alice = a.join("Alice", "1");
        bob = b.join("Bob", "2");
    }

    private static LegioNode start(String cluster, int port, int seed) {
        return LegioNode.start(LegioConfig.builder()
                .service(io.fginc.legio.files.api.LegioFiles.SERVICE)
                .service(io.fginc.legio.dataset.api.Datasets.SERVICE)
                .clusterName(cluster)
                .port(port)
                .portAutoIncrement(false)
                .persistIdentity(false)
                .bindAddress("127.0.0.1")
                .publicAddress("127.0.0.1")
                .seeds("127.0.0.1:" + seed)
                .multicast(false)
                .partitionCount(17)
                .banner(false)
                .build());
    }

    @AfterEach
    void stop() {
        if (second != null) second.close();
        if (first != null) first.close();
    }

    @Test
    void directoryPresenceTypingAndMessagesAreSharedAcrossMembers() {
        a.createRoom(alice, "design");
        assertThrows(IllegalArgumentException.class, () -> b.createRoom(bob, "design"));
        assertEquals(
                List.of("general", "dev", "detente", "design"),
                b.state(bob, "design").rooms().stream().map(Forum.Room::id).toList());
        assertEquals(List.of(alice, bob), a.state(alice, "design").online());
        a.typing(alice, "design");
        assertTrue(a.state(alice, "design").typing().isEmpty());
        assertEquals(List.of(alice), b.state(bob, "design").typing());
        assertTrue(b.state(bob, "dev").typing().isEmpty());

        a.post(alice, "design", "Bonjour à tous 👋");
        Forum.State snapshot = b.state(bob, "design");
        assertTrue(snapshot.typing().isEmpty());
        assertEquals("Bonjour à tous 👋", snapshot.messages().getFirst().text());
        assertTrue(b.state(bob, "general").messages().isEmpty());

        User renamed = a.rename(alice, "Zoé", "8");
        assertEquals(alice.id(), renamed.id());
        assertEquals(List.of(bob, renamed), b.state(bob, "design").online());
        assertEquals(alice, b.state(bob, "design").messages().getFirst().author());
        a.leave(renamed);
        assertEquals(List.of(bob), b.state(bob, "design").online());
    }

    @Test
    void onlyThePairCanSeeOrModifyPrivateMessagesAndAttachments() {
        User anotherAlice = b.join("Alice", "1");
        assertNotEquals(alice.id(), anotherAlice.id());
        String toBob = "dm:" + bob.id();
        String toAlice = "dm:" + alice.id();
        String file = UUID.randomUUID().toString();
        a.attach(alice, toBob, file, "été.pdf", null);
        Message attachment = b.state(bob, toAlice).messages().getFirst();
        assertEquals(file, attachment.attachment());
        assertEquals("été.pdf", attachment.filename());
        b.react(bob, toAlice, attachment.id(), "❤️");
        Message reacted = a.state(alice, toBob).messages().getFirst();
        assertEquals(file, reacted.attachment());
        assertEquals(List.of(bob.id()), reacted.reactions().get("❤️"));

        assertTrue(b.state(anotherAlice, toBob).messages().isEmpty());
        assertTrue(b.state(anotherAlice, toAlice).messages().isEmpty());
        assertTrue(b.state(bob, "general").messages().isEmpty());
        assertThrows(IllegalArgumentException.class, () -> b.react(anotherAlice, toAlice, attachment.id(), "❤️"));
        assertThrows(IllegalArgumentException.class, () -> b.state(anotherAlice, toAlice + ":" + bob.id()));
        assertThrows(IllegalArgumentException.class, () -> b.createRoom(bob, toAlice));
        a.leave(alice);
        assertEquals(reacted, b.state(bob, toAlice).messages().getFirst());
        assertThrows(IllegalArgumentException.class, () -> b.post(bob, toAlice, "still here?"));
    }

    @Test
    void concurrentVotesAndReactionsMergeAndCanBeChangedPerUser() throws Exception {
        a.poll(alice, "dev", "Quel langage ?", List.of("Java", "Kotlin"));
        String id = b.state(bob, "dev").messages().getFirst().id();
        try (var executor = Executors.newVirtualThreadPerTaskExecutor()) {
            var changes = List.of(
                    executor.submit(() -> a.vote(alice, "dev", id, 0)),
                    executor.submit(() -> b.vote(bob, "dev", id, 1)),
                    executor.submit(() -> a.react(alice, "dev", id, "🔥")),
                    executor.submit(() -> b.react(bob, "dev", id, "🔥")));
            for (var change : changes) change.get(20, TimeUnit.SECONDS);
        }
        Message poll = a.state(alice, "dev").messages().getFirst();
        assertEquals(Map.of(alice.id(), 0, bob.id(), 1), poll.votes());
        assertEquals(Set.of(alice.id(), bob.id()), Set.copyOf(poll.reactions().get("🔥")));
        a.vote(alice, "dev", id, 1);
        b.react(bob, "dev", id, "🔥");
        assertThrows(IllegalArgumentException.class, () -> b.vote(bob, "dev", id, 2));
        Message updated = b.state(bob, "dev").messages().getFirst();
        assertEquals(Map.of(alice.id(), 1, bob.id(), 1), updated.votes());
        assertEquals(List.of(alice.id()), updated.reactions().get("🔥"));
    }

    @Test
    void concurrentPostsRetainOneOrderedBoundedHistory() throws Exception {
        a.post(alice, "general", "oldest");
        try (var executor = Executors.newVirtualThreadPerTaskExecutor()) {
            var posts = new ArrayList<Future<?>>();
            for (int i = 0; i < 50; i++) {
                String text = Integer.toString(i);
                posts.add(executor.submit(() -> a.post(alice, "general", "a" + text)));
                posts.add(executor.submit(() -> b.post(bob, "general", "b" + text)));
            }
            for (var post : posts) post.get(30, TimeUnit.SECONDS);
        }
        List<Message> messages = a.state(alice, "general").messages();
        assertEquals(messages, b.state(bob, "general").messages());
        assertEquals(100, messages.size());
        assertEquals(100, messages.stream().map(Message::id).distinct().count());
        var texts = new HashSet<>(messages.stream().map(Message::text).toList());
        assertEquals(100, texts.size());
        assertFalse(texts.contains("oldest"));
    }

    @Test
    void invalidInputNeverCreatesMessages() {
        assertThrows(IllegalArgumentException.class, () -> a.join("  ", "2"));
        assertThrows(IllegalArgumentException.class, () -> a.rename(alice, "Alice", "9"));
        assertThrows(IllegalArgumentException.class, () -> a.post(alice, "unknown", "test"));
        assertThrows(IllegalArgumentException.class, () -> a.post(alice, "general", " "));
        assertThrows(IllegalArgumentException.class, () -> a.post(alice, "general", "x".repeat(2001)));
        assertThrows(IllegalArgumentException.class, () -> a.poll(alice, "general", "?", List.of("Oui", "oui ")));
        assertThrows(
                IllegalArgumentException.class,
                () -> a.attach(alice, "general", UUID.randomUUID().toString(), "../file", ""));
        assertTrue(b.state(bob, "general").messages().isEmpty());
    }
}

package io.fginc.legio;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.fginc.legio.api.LegioException;
import io.fginc.legio.compute.ComputeMessages.Kind;
import io.fginc.legio.compute.ComputeMessages.TaskAnswer;
import io.fginc.legio.compute.ComputeMessages.TaskRequest;
import io.fginc.legio.internal.net.Messenger;
import io.fginc.legio.internal.net.TcpTransport;
import io.fginc.legio.internal.time.HybridClock;
import io.fginc.legio.internal.time.SystemClock;
import io.fginc.legio.internal.time.ThreadScheduler;
import io.fginc.legio.spi.Address;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.function.UnaryOperator;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

/**
 * Without cluster secret nor TLS a node stays on loopback, refuses to be reached from the network
 * unless told it may, and runs the tasks of its members only.
 */
class ClosedByDefaultTest {

    private static final String SECRET = "a-cluster-secret-of-32-characters";

    private final List<LegioNode> started = new CopyOnWriteArrayList<>();
    private final String cluster = "closed-" + UUID.randomUUID();

    @AfterEach
    void stop() {
        started.forEach(l -> l.node().crash());
    }

    @Test
    void withoutSecretANodeListensOnLoopbackOnly() {
        assertEquals("127.0.0.1", LegioConfig.builder().build().bindAddress());
        assertEquals(
                "0.0.0.0", LegioConfig.builder().clusterSecret(SECRET).build().bindAddress());
        assertEquals("0.0.0.0", LegioConfig.builder().insecure(true).build().bindAddress());
        assertEquals(
                "10.1.2.3",
                LegioConfig.builder().bindAddress("10.1.2.3").build().bindAddress());

        LegioNode legio = start(b -> b);
        assertEquals("127.0.0.1", legio.localMember().host(), "announced on loopback too");
    }

    @Test
    void aNodeReachableFromTheNetworkWithoutSecretRefusesToStart() {
        for (UnaryOperator<LegioConfig.Builder> exposed : List.<UnaryOperator<LegioConfig.Builder>>of(
                b -> b.bindAddress("0.0.0.0"), b -> b.publicAddress("10.1.2.3"), b -> b.seeds("10.1.2.3:5701"))) {
            LegioException refused = assertThrows(LegioException.class, () -> start(exposed));
            assertTrue(refused.getMessage().startsWith("Refusing to start"), refused.getMessage());
            assertTrue(refused.getMessage().contains("LEGIO_CLUSTER_SECRET"), refused.getMessage());
            assertTrue(refused.getMessage().contains("LEGIO_INSECURE=true"), refused.getMessage());
        }
    }

    @Test
    void aSecretOrAnExplicitOptOutLetsItListenOnEveryInterface() {
        LegioNode secured = start(b -> b.bindAddress("0.0.0.0").clusterSecret(SECRET));
        assertTrue(secured.node().isRunning());
        LegioNode insecure = start(b -> b.bindAddress("0.0.0.0").insecure(true));
        assertTrue(insecure.node().isRunning());
    }

    @Test
    void theOptOutIsTrueOrFalseNothingElse() {
        assertTrue(LegioConfig.builder()
                .environment(Map.of("LEGIO_INSECURE", "TRUE"))
                .build()
                .insecure());
        assertFalse(LegioConfig.builder()
                .environment(Map.of("LEGIO_INSECURE", "false"))
                .build()
                .insecure());
        IllegalArgumentException refused = assertThrows(
                IllegalArgumentException.class,
                () -> LegioConfig.builder().environment(Map.of("LEGIO_INSECURE", "yes")));
        assertTrue(refused.getMessage().contains("LEGIO_INSECURE"), refused.getMessage());
    }

    @Test
    void aTaskFromAHostOutsideTheViewIsRefused() throws Exception {
        int[] ports = TestPorts.free(2);
        LegioNode legio = start(b -> b.port(ports[0]));
        ThreadScheduler scheduler = new ThreadScheduler();
        TcpTransport transport = new TcpTransport("127.0.0.1", ports[1], false, Duration.ofSeconds(2));
        Messenger stranger = new Messenger(
                transport,
                scheduler,
                Duration.ofSeconds(5),
                new HybridClock(SystemClock.INSTANCE, Duration.ofSeconds(5)));
        io.fginc.legio.internal.node.TestCall.register(stranger);
        stranger.start();
        try {
            Mandatum<Object> task = context -> context.legio().memberMap("ran").put("task", "ran");
            Member caller = new Member(UUID.randomUUID().toString(), "127.0.0.1", ports[1], false);
            TaskRequest request =
                    new TaskRequest(1, 1, caller, Kind.CALL, null, null, new int[0], TaskCodec.encode(task));
            var bytes = new java.io.ByteArrayOutputStream();
            request.write(new java.io.DataOutputStream(bytes));
            var target =
                    legio.serviceDirectory().targets(ClusterExecutor.SERVICE).getFirst();
            var reply = io.fginc.legio.internal.node.TestCall.send(
                    stranger,
                    scheduler,
                    new Address("127.0.0.1", ports[0]),
                    target,
                    Integer.toString(TaskRequest.TYPE.id()),
                    bytes.toByteArray());
            assertEquals(TaskAnswer.TYPE.id(), reply.readInt());
            TaskAnswer answer = TaskAnswer.TYPE.reader().read(reply);
            assertFalse(answer.accepted(), "a stranger's task is accepted");
            assertEquals("not a member", answer.reason());
            Thread.sleep(300);
            assertTrue(legio.memberMap("ran").isEmpty(), "the task ran");
        } finally {
            transport.close();
            scheduler.close();
        }
    }

    private LegioNode start(UnaryOperator<LegioConfig.Builder> settings) {
        LegioConfig.Builder builder = LegioConfig.builder()
                .service(ClusterExecutor.SERVICE)
                .clusterName(cluster)
                .multicast(false)
                .persistIdentity(false)
                .banner(false)
                .joinWait(Duration.ofMillis(100));
        LegioNode legio = LegioNode.start(settings.apply(builder).build());
        started.add(legio);
        return legio;
    }
}

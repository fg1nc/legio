package io.fginc.legio.server;

import static io.fginc.legio.api.protocol.ServiceWire.fields;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.fginc.legio.ClusterExecutor;
import io.fginc.legio.LegioConfig;
import io.fginc.legio.LegioNode;
import io.fginc.legio.PersistenceInfo;
import io.fginc.legio.Redundancy;
import io.fginc.legio.TestPorts;
import io.fginc.legio.Topology;
import io.fginc.legio.api.Compute.Receipt;
import io.fginc.legio.api.Compute.Task;
import io.fginc.legio.batch.Batch;
import io.fginc.legio.internal.net.TcpTransport;
import io.fginc.legio.operations.ComputeWire;
import io.fginc.legio.spi.Address;
import io.fginc.legio.spi.RequestHandler;
import io.fginc.legio.spi.Transport;
import java.io.ByteArrayOutputStream;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.Callable;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeoutException;
import java.util.zip.ZipEntry;
import java.util.zip.ZipOutputStream;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

/**
 * A request about a job whose answer got lost between the members is answered 504, never as a refusal. The
 * member under test sends its changes to the jobs, which the others apply, and loses what they answer.
 */
@Timeout(120)
class UnknownOutcomeTest {
    private static final String TOKEN = "operator-of-the-jobs";
    private static final String JOBS = ClusterExecutor.SERVICE.controlPrefix() + "jobs";
    private static final String SUBMITTER = "member-0";
    private static final String SUBMISSION =
            "Unknown submission outcome. Retry the identical definition with the same ID.";
    private static final String TASK = "Unknown task outcome. Check task status.";

    private static final List<LegioNode> nodes = new ArrayList<>();
    private static final HttpClient http = HttpClient.newHttpClient();
    private static volatile boolean losing;
    private static LegioNode node;
    private static HttpApi api;

    /** Carries everything, but fails the answers to the changes of jobs while {@link #losing}. */
    private record Lossy(Transport real) implements Transport {
        @Override
        public int port() {
            return real.port();
        }

        @Override
        public void start(RequestHandler handler) {
            real.start(handler);
        }

        @Override
        public CompletableFuture<byte[]> request(Address to, byte[] payload, Duration timeout) {
            var answer = real.request(to, payload, timeout);
            if (!losing || !changesJob(payload)) return answer;
            return answer.thenCompose(lost -> CompletableFuture.failedFuture(new TimeoutException("answer lost")));
        }

        /** A change carries the job itself, with its submitter. A read only carries its name. */
        private static boolean changesJob(byte[] payload) {
            String text = new String(payload, StandardCharsets.ISO_8859_1);
            return text.contains(JOBS) && text.contains(SUBMITTER);
        }

        @Override
        public void close() {
            real.close();
        }
    }

    @BeforeAll
    static void open(@TempDir Path dir) throws Exception {
        int[] ports = TestPorts.free(3);
        String cluster = UUID.randomUUID().toString();
        for (int i = 0; i < ports.length; i++) {
            String name = "member-" + i;
            var config = LegioConfig.builder()
                    .service(Batch.COORDINATION)
                    .clusterName(cluster)
                    .nodeId(name)
                    .cpVoters(SUBMITTER, "member-1", "member-2")
                    .partitionCount(7)
                    .port(ports[i])
                    .portAutoIncrement(false)
                    .seeds("127.0.0.1:" + ports[0])
                    .bindAddress("127.0.0.1")
                    .publicAddress("127.0.0.1")
                    .multicast(false)
                    .banner(false)
                    .dataDir(dir.resolve(name))
                    .persistentMaps(DurableBatchesApi.DEFAULT_OBJECTS + "*", "results")
                    .persistenceSync(LegioConfig.PersistenceSync.ALWAYS)
                    .topology(Topology.of("", "machine-" + i));
            if (i == 0) config.transportFactory(settings -> new Lossy(TcpTransport.FACTORY.open(settings)));
            nodes.add(LegioNode.start(config.build()));
        }
        node = nodes.getFirst();
        await(
                "every copy",
                () -> nodes.stream()
                        .allMatch(member -> member.isReady()
                                && member.members().size() == nodes.size()
                                && member.persistence().phase() == PersistenceInfo.Phase.SERVING
                                && member.info().redundancy() == Redundancy.SAFE));
        api = HttpApi.local(node, HttpSecurity.fromEnvironment(Map.of("LEGIO_HTTP_TOKEN", TOKEN)), false);
        node.applications()
                .deploy(
                        "tasks",
                        Map.of(
                                example.MemberName.class.getName(), classFile(example.MemberName.class),
                                example.WaitingTask.class.getName(), classFile(example.WaitingTask.class)));
    }

    @AfterEach
    void answerAgain() {
        losing = false;
    }

    @AfterAll
    static void close() {
        http.close();
        if (api != null) api.close();
        nodes.forEach(LegioNode::close);
    }

    private static void await(String what, Callable<Boolean> condition) throws Exception {
        long deadline = System.nanoTime() + Duration.ofSeconds(60).toNanos();
        while (!condition.call()) {
            if (System.nanoTime() > deadline) throw new AssertionError("Timed out waiting for " + what);
            Thread.sleep(20);
        }
    }

    private static byte[] classFile(Class<?> type) throws Exception {
        try (var in = type.getResourceAsStream("/" + type.getName().replace('.', '/') + ".class")) {
            return in.readAllBytes();
        }
    }

    private static HttpResponse<String> post(String path, byte[] body) throws Exception {
        var request = HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + api.port() + path))
                .header("Authorization", "Bearer " + TOKEN)
                .POST(HttpRequest.BodyPublishers.ofByteArray(body))
                .build();
        return http.send(request, HttpResponse.BodyHandlers.ofString());
    }

    private static String sent(String path, String body) throws Exception {
        var response = post(path, body.getBytes(StandardCharsets.UTF_8));
        assertEquals(200, response.statusCode(), path + " " + response.body());
        return response.body().strip();
    }

    private static String lost(String path, String body) throws Exception {
        losing = true;
        var response = post(path, body.getBytes(StandardCharsets.UTF_8));
        losing = false;
        assertEquals(504, response.statusCode(), path + " " + response.body());
        return response.body().strip();
    }

    private static String error(String message) {
        return "{\"error\":\"" + message + "\"}";
    }

    /** An identifier whose job this member holds first. */
    private static String heldBy(String member) {
        var anyMap = node.<String, String>memberMap("signals");
        while (true) {
            String id = "job-" + UUID.randomUUID();
            if (anyMap.ownerOf(id).orElseThrow().uuid().equals(member)) return id;
        }
    }

    private static String submission(String id, Class<?> task) {
        return fields(
                id,
                ComputeWire.encode(new Task("tasks", task.getName())),
                fields(),
                fields(),
                Duration.ofHours(1).toMillis());
    }

    private static String state(String id) throws Exception {
        String status = sent("/portable/task/status", fields(id));
        return ComputeWire.job(ComputeWire.read(status, 1).getFirst()).state();
    }

    private static Receipt receipt(String answer) {
        return ComputeWire.receipt(answer);
    }

    @Test
    void aSubmissionIsAcceptedOnceItIsSentAgain() throws Exception {
        for (String path : List.of("/portable/task/submit", "/portable/compute/submit-detached")) {
            for (String holder : List.of(SUBMITTER, "member-1")) {
                String body = submission(heldBy(holder), example.MemberName.class);
                assertEquals(error(SUBMISSION), lost(path, body));
                assertFalse(receipt(sent(path, body)).created(), "recorded by the first request");
            }
        }
    }

    @Test
    void aTaskMayHaveChanged() throws Exception {
        for (String operation : List.of("take", "release")) {
            String id = heldBy("member-1");
            sent("/portable/task/submit", submission(id, example.MemberName.class));
            await("the result of " + id, () -> state(id).equals("SUCCEEDED"));
            assertEquals(error(TASK), lost("/portable/task/" + operation, fields(id)));
        }
        String id = heldBy("member-1");
        sent("/portable/task/submit", submission(id, example.WaitingTask.class));
        await("the start of " + id, () -> state(id).equals("RUNNING"));
        assertEquals(error(TASK), lost("/portable/task/cancel", fields(id)));
        await("the cancellation", () -> state(id).equals("CANCELLED"));
    }

    @Test
    void aDurableBatchIsAcceptedOnceItIsSentAgain() throws Exception {
        var jar = new ByteArrayOutputStream();
        try (var zip = new ZipOutputStream(jar)) {
            zip.putNextEntry(new ZipEntry("example/Twice.class"));
            zip.write(classFile(example.Twice.class));
        }
        var frozen = post("/batches/code?format=fields", jar.toByteArray());
        assertEquals(200, frozen.statusCode(), frozen.body());
        String id = heldBy("member-1");
        String form = "id=" + id + "&class=example.Twice&from=0&to=10&output=results&code="
                + ComputeWire.read(frozen.body().strip(), 1).getFirst();
        String answer = lost("/batches/submit", form);
        assertTrue(
                answer.startsWith("{\"error\":\"Durable batch " + id + " may have been accepted; send it again ("),
                answer);
        assertFalse(receipt(sent("/batches/submit?format=fields", form)).created());
    }
}

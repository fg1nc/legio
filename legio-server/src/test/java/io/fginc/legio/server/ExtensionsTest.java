package io.fginc.legio.server;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;
import io.fginc.legio.ClusterExecutor;
import io.fginc.legio.LegioConfig;
import io.fginc.legio.LegioNode;
import io.fginc.legio.Mandatum;
import io.fginc.legio.TaskContext;
import io.fginc.legio.jdbc.server.JdbcOperation;
import io.fginc.legio.server.spi.Access;
import io.fginc.legio.server.spi.AdminAction;
import io.fginc.legio.server.spi.AuditSink;
import io.fginc.legio.server.spi.ServerExtension;
import io.fginc.legio.server.spi.SignIn;
import java.net.InetAddress;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.function.BiConsumer;
import java.util.function.Supplier;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.slf4j.LoggerFactory;

/** Who enters, and with which rights, when extensions work, fail or are missing. */
@Timeout(60)
class ExtensionsTest {
    private static final String TOKEN = "test-operator-credential";
    private static final String READER = "test-reader-credential";
    private static LegioNode legio;
    private static HttpClient http;

    @BeforeAll
    static void start() {
        legio = LegioNode.start(LegioConfig.builder()
                .clusterName("extensions-" + java.util.UUID.randomUUID())
                .multicast(false)
                .persistIdentity(false)
                .bindAddress("127.0.0.1")
                .publicAddress("127.0.0.1")
                .banner(false)
                .build());
        legio.<String, String>map("prices").put("bread", "2");
        legio.<String, String>map("orders").put("1", "bread");
        http = HttpClient.newHttpClient();
    }

    @AfterAll
    static void stop() {
        http.close();
        legio.shutdown();
    }

    /** An extension made of its parts. */
    private static class Sample implements ServerExtension.Provider, ServerExtension {
        private final String name;
        int contract = CONTRACT;
        SignIn signIn;
        AuditSink audit;
        AuditSink operations;
        BiConsumer<AdminAction, UUID> executions;
        RuntimeException onStart;
        Error onJoined;
        int closed;

        Sample(String name) {
            this.name = name;
        }

        @Override
        public String name() {
            return name;
        }

        @Override
        public int contract() {
            return contract;
        }

        @Override
        public ServerExtension start(Map<String, String> environment) {
            if (onStart != null) throw onStart;
            return this;
        }

        @Override
        public void joined(LegioNode node) {
            if (onJoined != null) throw onJoined;
        }

        @Override
        public Optional<SignIn> signIn() {
            return Optional.ofNullable(signIn);
        }

        @Override
        public Optional<AuditSink> audit() {
            return Optional.ofNullable(audit);
        }

        @Override
        public Optional<AuditSink> operationAudit() {
            return Optional.ofNullable(operations);
        }

        @Override
        public Optional<BiConsumer<AdminAction, UUID>> executionAudit() {
            return Optional.ofNullable(executions);
        }

        @Override
        public void close() {
            closed++;
        }
    }

    private static Sample signsIn(String name, String credential, Access access) {
        var sample = new Sample(name);
        sample.signIn = request ->
                request.header("Authorization").filter(credential::equals).map(c -> access);
        return sample;
    }

    private static Access named(String name) {
        return () -> name;
    }

    private static Access reader(String name) {
        return new Access() {
            @Override
            public String name() {
                return name;
            }

            @Override
            public boolean map(String map, boolean write) {
                return !write;
            }
        };
    }

    private static Access administrator(String name) {
        return new Access() {
            @Override
            public String name() {
                return name;
            }

            @Override
            public boolean operator() {
                return true;
            }
        };
    }

    private static Extensions extensions(String names, Sample... installed) {
        return extensions(legio, names, installed);
    }

    private static Extensions extensions(LegioNode member, String names, Sample... installed) {
        List<Supplier<ServerExtension.Provider>> found = new ArrayList<>();
        for (Sample sample : installed) found.add(() -> sample);
        var extensions = Extensions.start(Map.of("LEGIO_EXTENSIONS", names), found);
        extensions.joined(member);
        return extensions;
    }

    private interface Check {
        void with(HttpApi api) throws Exception;
    }

    private static void serve(Extensions extensions, Map<String, String> tokens, Check check) throws Exception {
        try (extensions;
                var api = HttpApi.start(
                        legio, 0, false, false, extensions.protect(HttpSecurity.fromEnvironment(tokens)), null)) {
            check.with(api);
        }
    }

    private static HttpResponse<String> send(HttpApi api, String method, String path, String... headers)
            throws Exception {
        var request = HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + api.port() + path))
                .method(method, HttpRequest.BodyPublishers.noBody());
        if (headers.length > 0) request.headers(headers);
        return http.send(request.build(), HttpResponse.BodyHandlers.ofString());
    }

    private static int status(HttpApi api, String method, String path, String... headers) throws Exception {
        return send(api, method, path, headers).statusCode();
    }

    @Test
    void anInstalledExtensionThatIsNotNamedChangesNothing() throws Exception {
        var open = HttpSecurity.fromEnvironment(Map.of());
        var none = Extensions.start(Map.of(), () -> {
            throw new AssertionError("no provider is looked for");
        });
        assertNull(none.protect(open).authenticator());
        var tokens = HttpSecurity.fromEnvironment(Map.of("LEGIO_HTTP_TOKEN", TOKEN));
        assertEquals(tokens.authenticator(), none.protect(tokens).authenticator());
    }

    /** An API that an extension protects, or should have protected, answers 401: it can keep every interface. */
    @Test
    void onlyAnExtensionThatSignsInOpensTheAddress() {
        try (var signing = extensions("ldap", signsIn("ldap", "Person alice", reader("alice")));
                var lost = extensions("ldap");
                var auditing = extensions("audit", new Sample("audit"))) {
            assertEquals(HttpAddress.ALL, HttpAddress.choose(null, signing.protect(HttpSecurity.NONE)));
            assertEquals(HttpAddress.ALL, HttpAddress.choose(null, lost.protect(HttpSecurity.NONE)));
            assertEquals(HttpAddress.LOOPBACK, HttpAddress.choose(null, auditing.protect(HttpSecurity.NONE)));
        }
    }

    @Test
    void aSignedInCallerHasOnlyTheRightsOfItsAccess() throws Exception {
        serve(extensions("ldap", signsIn("ldap", "Person alice", reader("alice"))), Map.of(), api -> {
            String[] alice = {"Authorization", "Person alice"};
            assertEquals(200, status(api, "GET", "/maps/prices/bread", alice));
            assertEquals(403, status(api, "PUT", "/maps/prices/bread", alice));
            assertEquals(403, status(api, "GET", "/members", alice));
            assertEquals(403, status(api, "PUT", "/cluster/state?value=ACTIVE", alice));
            assertEquals(403, status(api, "GET", "/maps/__legio.x/key", alice), "Legio's own maps");
            var refused = send(api, "GET", "/maps/prices/bread", "Authorization", "Person bob");
            assertEquals(401, refused.statusCode());
            assertTrue(refused.headers().firstValue("WWW-Authenticate").isPresent());
            assertEquals(401, status(api, "GET", "/maps/prices/bread"));
            assertEquals(200, status(api, "GET", "/health/live"));
        });
    }

    @Test
    void everyRightIsRefusedByDefault() throws Exception {
        serve(extensions("ldap", signsIn("ldap", "Person bob", named("bob"))), Map.of(), api -> {
            assertEquals(403, status(api, "GET", "/maps/prices/bread", "Authorization", "Person bob"));
            assertEquals(403, status(api, "GET", "/members", "Authorization", "Person bob"));
        });
    }

    /** Reads the metrics and the maps, or is confined to the metrics as the default says. */
    private static Access monitor(String name, Supplier<Boolean> metricsOnly) {
        return new Access() {
            @Override
            public String name() {
                return name;
            }

            @Override
            public boolean metrics() {
                return true;
            }

            @Override
            public boolean metricsOnly() {
                return metricsOnly == null ? Access.super.metricsOnly() : metricsOnly.get();
            }

            @Override
            public boolean map(String map, boolean write) {
                return !write;
            }
        };
    }

    @Test
    void anExtensionGrantsTheMetricsAloneOrWithMaps() throws Exception {
        var callers = extensions(
                "scraper,desk,failing,ldap",
                signsIn("scraper", "Person scraper", monitor("scraper", null)),
                signsIn("desk", "Person desk", monitor("desk", () -> false)),
                signsIn("failing", "Person failing", monitor("failing", () -> {
                    throw new IllegalStateException("rights unavailable");
                })),
                signsIn("ldap", "Person bob", named("bob")));
        serve(callers, Map.of(), api -> {
            for (String person : List.of("scraper", "desk", "failing")) {
                String[] caller = {"Authorization", "Person " + person};
                assertEquals(200, status(api, "GET", "/metrics", caller), person);
                assertEquals(403, status(api, "GET", "/members", caller), person);
                int data = person.equals("desk") ? 200 : 403;
                for (String path : List.of("/maps/prices/bread", "/api/maps", "/structures/id"))
                    assertEquals(data, status(api, "GET", path, caller), person + " " + path);
            }
            // An extension that knows nothing of this right keeps its callers as they were.
            assertEquals(403, status(api, "GET", "/metrics", "Authorization", "Person bob"));
            assertEquals(200, status(api, "GET", "/api/maps", "Authorization", "Person bob"));
            assertEquals(200, status(api, "GET", "/structures/id", "Authorization", "Person bob"));
        });
    }

    @Test
    void theTokensOfTheServerStillWorkWhenASignInFails() throws Exception {
        var broken = new Sample("ldap");
        broken.signIn = request -> {
            throw new IllegalStateException("directory unreachable");
        };
        var tokens = Map.of("LEGIO_HTTP_TOKEN", TOKEN, "LEGIO_HTTP_CLIENTS", "desk:" + READER + ":read=prices");
        serve(extensions("ldap", broken), tokens, api -> {
            assertEquals(200, status(api, "GET", "/members", "Authorization", "Bearer " + TOKEN));
            assertEquals(200, status(api, "GET", "/maps/prices/bread", "Authorization", "Bearer " + READER));
            assertEquals(403, status(api, "GET", "/maps/orders/1", "Authorization", "Bearer " + READER));
            assertEquals(401, status(api, "GET", "/members", "Authorization", "Person alice"));
        });
    }

    @Test
    void theNextExtensionAnswersWhenTheFirstDoesNotKnowTheCaller() throws Exception {
        var both = extensions(
                "ldap, badges",
                signsIn("badges", "Badge 7", administrator("7")),
                signsIn("ldap", "Person alice", reader("alice")));
        serve(both, Map.of(), api -> {
            var welcome = send(api, "GET", "/members", "Authorization", "Badge 7");
            assertEquals(200, welcome.statusCode());
            assertTrue(welcome.headers().firstValue("WWW-Authenticate").isEmpty());
            assertEquals(200, status(api, "GET", "/maps/prices/bread", "Authorization", "Person alice"));
        });
    }

    @Test
    void aCookieAuthenticatesNobodyBecauseAnotherSiteCanSendIt() throws Exception {
        var cookies = new Sample("cookies");
        cookies.signIn = request -> request.header("cookie").map(c -> administrator("anyone"));
        serve(
                extensions("cookies", cookies),
                Map.of(),
                api -> assertEquals(401, status(api, "GET", "/members", "Cookie", "session=1")));
    }

    @Test
    void anUnusableNameOrAnExceptionInTheRightsRefuses() throws Exception {
        var throwing = new Access() {
            @Override
            public String name() {
                return "eve";
            }

            @Override
            public boolean map(String map, boolean write) {
                throw new IllegalStateException("rights unavailable");
            }
        };
        var both = extensions(
                "names,rights",
                signsIn("names", "Person x", administrator("two\nlines")),
                signsIn("rights", "Person eve", throwing));
        serve(both, Map.of(), api -> {
            assertEquals(401, status(api, "GET", "/members", "Authorization", "Person x"));
            assertEquals(403, status(api, "GET", "/maps/prices/bread", "Authorization", "Person eve"));
        });
    }

    private record Echo(String value) implements Mandatum<String> {
        @Override
        public String call(TaskContext context) {
            return value;
        }
    }

    @Test
    void executionListenersAreOptInIndependentAndUnsubscribedOnClose() throws Exception {
        assertTrue(new ServerExtension() {}.executionAudit().isEmpty());
        List<AdminAction> httpEvents = new CopyOnWriteArrayList<>();
        var legacy = new Sample("legacy");
        legacy.audit = httpEvents::add;
        legacy.operations = httpEvents::add;
        var broken = new Sample("broken");
        broken.executions = (action, id) -> {
            if (action.result().equals("submitted")) throw new IllegalStateException("private error");
            throw new NoClassDefFoundError("missing class");
        };
        var observer = new Sample("observer");
        List<AdminAction> events = new CopyOnWriteArrayList<>();
        List<UUID> executions = new CopyOnWriteArrayList<>();
        var done = new CountDownLatch(1);
        observer.executions = (action, id) -> {
            events.add(action);
            executions.add(id);
            if (action.result().equals("succeeded")) done.countDown();
        };
        try (var node = LegioNode.start(LegioConfig.builder()
                .clusterName("execution-" + UUID.randomUUID())
                .multicast(false)
                .persistIdentity(false)
                .bindAddress("127.0.0.1")
                .publicAddress("127.0.0.1")
                .service(ClusterExecutor.SERVICE)
                .javaSerializationAllow(Echo.class.getName())
                .banner(false)
                .build())) {
            var jobs = node.jobs();
            try (var loaded = extensions(node, "legacy,broken,observer", legacy, broken, observer)) {
                assertTrue(loaded.protect(HttpSecurity.NONE).operations().isPresent());
                assertTrue(jobs.submit("private-name", new Echo("private-value")));
                assertTrue(done.await(20, TimeUnit.SECONDS));
                assertEquals("private-value", jobs.result("private-name"));
                UUID id = jobs.executionId("private-name").orElseThrow();
                assertEquals(List.of(id, id), executions);
                assertEquals(
                        List.of("submitted", "succeeded"),
                        events.stream().map(AdminAction::result).toList());
                for (AdminAction action : events) {
                    assertEquals(node.localMember().uuid(), action.member());
                    assertEquals("compute.execution", action.action());
                    assertEquals("cluster", action.actor());
                    assertEquals("", action.source());
                    assertEquals(0, action.status());
                    assertFalse(action.toString().contains("private-"));
                }
                assertTrue(httpEvents.isEmpty());
            }
            assertEquals(1, observer.closed);
            assertTrue(jobs.submit("after-close", new Echo("done")));
            assertEquals(2, events.size());
        }
    }

    @Test
    void localOperationLoggingRequiresAnExplicitBoolean() {
        assertThrows(
                IllegalArgumentException.class,
                () -> HttpSecurity.fromEnvironment(Map.of("LEGIO_LOG_OPERATIONS", "sometimes")));
    }

    @Test
    void localOperationLogsExcludeTargetsAndLeaveHistoryAndExtensionsAlone() throws Exception {
        var logger = (Logger) LoggerFactory.getLogger(OperationAudit.class);
        var previous = logger.getLevel();
        var events = new ListAppender<ILoggingEvent>();
        events.start();
        logger.addAppender(events);
        logger.setLevel(Level.INFO);
        try {
            var sample = new Sample("sample");
            var received = new CopyOnWriteArrayList<AdminAction>();
            sample.operations = received::add;
            for (var settings : List.of(Map.<String, String>of(), Map.of("LEGIO_LOG_OPERATIONS", "false"))) {
                serve(extensions("sample", sample), settings, api -> {
                    assertEquals(404, status(api, "GET", "/maps/private-log-map/private-none"));
                    assertEquals("[]", api.audit().snapshot());
                });
            }
            assertEquals(2, received.size());
            assertTrue(events.list.isEmpty());
            serve(extensions(""), Map.of("LEGIO_LOG_OPERATIONS", "true", "LEGIO_HTTP_TOKEN", TOKEN), api -> {
                assertEquals(
                        201,
                        status(
                                api,
                                "PUT",
                                "/v1/maps/private-log-map/entries/private-item",
                                "Authorization",
                                "Bearer " + TOKEN));
                assertEquals("[]", api.audit().snapshot());
            });
            assertEquals(1, events.list.size());
            serve(
                    extensions("sample", sample),
                    Map.of("LEGIO_LOG_OPERATIONS", "true", "LEGIO_HTTP_CLIENTS", "viewer:" + READER + ":read=prices"),
                    api -> {
                        assertEquals(
                                403,
                                status(
                                        api,
                                        "POST",
                                        "/compute/submit?id=private-id",
                                        "Authorization",
                                        "Bearer " + READER));
                        api.audit()
                                .jdbc(new JdbcOperation(
                                        Instant.EPOCH,
                                        InetAddress.getLoopbackAddress(),
                                        Optional.of("reader"),
                                        JdbcOperation.Kind.READ,
                                        List.of("private-table"),
                                        JdbcOperation.Outcome.ACCEPTED,
                                        200));
                        assertEquals("[]", api.audit().snapshot());
                    });
            assertEquals(4, received.size());
            var lines =
                    events.list.stream().map(ILoggingEvent::getFormattedMessage).toList();
            assertEquals(3, lines.size());
            assertTrue(lines.get(0).contains("data.map.write"));
            assertTrue(lines.get(1).contains("compute.submit"));
            assertTrue(lines.get(1).contains("refused"));
            assertTrue(lines.get(1).contains("viewer"));
            assertTrue(lines.get(2).contains("data.sql.read"));
            assertTrue(lines.get(2).contains("reader"));
            for (String secret : List.of("private-", TOKEN, READER, "target")) {
                assertFalse(lines.toString().contains(secret));
            }
        } finally {
            logger.detachAppender(events);
            logger.setLevel(previous);
            events.stop();
        }
    }

    @Test
    void operationsAreOptInRedactedAndSeparateFromAdministration() throws Exception {
        List<AdminAction> operations = new CopyOnWriteArrayList<>();
        List<AdminAction> admin = new CopyOnWriteArrayList<>();
        var legacy = new Sample("legacy");
        legacy.audit = admin::add;
        var broken = new Sample("broken");
        broken.operations = action -> {
            throw new IllegalStateException("offline");
        };
        var observer = new Sample("observer");
        observer.operations = operations::add;
        String auth = "Bearer " + TOKEN;
        serve(
                extensions("legacy,broken,observer", legacy, broken, observer),
                Map.of("LEGIO_HTTP_TOKEN", TOKEN, "LEGIO_HTTP_CLIENTS", "viewer:" + READER + ":read=prices"),
                api -> {
                    assertEquals(
                            201, status(api, "PUT", "/v1/maps/private-map/entries/private-key", "Authorization", auth));
                    assertEquals(200, status(api, "GET", "/maps/prices/bread", "Authorization", "Bearer " + READER));
                    assertEquals(403, status(api, "DELETE", "/maps/prices/bread", "Authorization", "Bearer " + READER));
                    assertEquals(
                            409,
                            status(
                                    api,
                                    "GET",
                                    "/compute/jobs",
                                    "Authorization",
                                    auth)); // No job service on this member.
                    assertEquals(
                            403,
                            status(api, "POST", "/compute/submit?id=private-id", "Authorization", "Bearer " + READER));
                    assertEquals(
                            403,
                            status(api, "POST", "/compute/private-operation", "Authorization", "Bearer " + READER));
                    assertEquals(200, status(api, "PUT", "/cluster/state?value=ACTIVE", "Authorization", auth));
                    assertEquals(200, status(api, "GET", "/cluster/audit", "Authorization", auth));
                    assertEquals(
                            List.of("state.active"),
                            admin.stream().map(AdminAction::action).toList());
                    assertEquals(
                            List.of(
                                    "data.map.write",
                                    "data.map.read",
                                    "data.map.delete",
                                    "compute.jobs",
                                    "compute.submit",
                                    "compute.unknown"),
                            operations.stream().map(AdminAction::action).toList());
                    assertEquals("viewer", operations.get(1).actor());
                    assertEquals("refused", operations.get(2).result());
                    assertEquals(409, operations.get(3).status());
                    assertEquals(401, status(api, "GET", "/v1/maps/private-map/entries/private-key"));
                    for (int i = 0; i < 500 && operations.size() < 7; i++) Thread.sleep(10);
                    assertEquals(7, operations.size());
                    assertEquals("unauthenticated", operations.getLast().actor());
                    assertEquals(401, operations.getLast().status());
                    for (String secret : List.of("private-", TOKEN, READER, "bread"))
                        assertFalse(operations.toString().contains(secret));
                });
    }

    @Test
    void theAuditNamesTheExtensionAndAFailingSinkStopsNothing() throws Exception {
        List<AdminAction> seen = new CopyOnWriteArrayList<>();
        var broken = new Sample("broken");
        broken.audit = action -> {
            throw new IllegalStateException("disk full");
        };
        var ldap = signsIn("ldap", "Person operator", administrator("operator"));
        ldap.audit = seen::add;
        serve(extensions("broken,ldap", broken, ldap), Map.of(), api -> {
            assertEquals(200, status(api, "PUT", "/cluster/state?value=ACTIVE", "Authorization", "Person operator"));
            assertEquals(1, seen.size(), "recorded before the answer");
            assertEquals(401, status(api, "PUT", "/cluster/state?value=PASSIVE"));
            // An unknown caller is refused first, then recorded.
            for (int i = 0; i < 500 && seen.size() < 2; i++) Thread.sleep(10);
            assertEquals(
                    List.of("ldap:operator state.active accepted 200", "unauthenticated state.passive refused 401"),
                    seen.stream()
                            .map(a -> a.actor() + " " + a.action() + " " + a.result() + " " + a.status())
                            .toList());
            assertEquals(legio.localMember().uuid(), seen.getFirst().member());
            assertEquals("127.0.0.1", seen.getFirst().source());
        });
    }

    @Test
    void theAnswerWaitsForTheAudit() throws Exception {
        var recording = new CountDownLatch(1);
        var recorded = new CountDownLatch(1);
        var slow = new Sample("slow");
        slow.audit = action -> {
            recording.countDown();
            try {
                recorded.await();
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        };
        serve(extensions("slow", slow), Map.of(), api -> {
            var answer = CompletableFuture.supplyAsync(() -> {
                try {
                    return status(api, "PUT", "/cluster/state?value=ACTIVE");
                } catch (Exception e) {
                    throw new CompletionException(e);
                }
            });
            try {
                assertTrue(recording.await(30, TimeUnit.SECONDS));
                assertThrows(TimeoutException.class, () -> answer.get(300, TimeUnit.MILLISECONDS));
            } finally {
                recorded.countDown();
            }
            assertEquals(200, answer.get(30, TimeUnit.SECONDS));
        });
    }

    @Test
    void anExtensionLeftOutClosesTheApiToCallersWithoutAToken() throws Exception {
        var old = new Sample("ldap");
        old.contract = ServerExtension.CONTRACT + 1;
        var refusing = new Sample("ldap");
        refusing.onStart = new IllegalArgumentException("LDAP_URL is missing");
        var failing = new Sample("ldap");
        failing.onJoined = new NoSuchMethodError("moved");
        Sample[][] cases = {{}, {old}, {refusing}, {failing}, {new Sample("ldap"), new Sample("ldap")}};
        for (Sample[] installed : cases) {
            serve(extensions("ldap", installed), Map.of(), api -> {
                assertEquals(401, status(api, "GET", "/maps/prices/bread"));
                assertEquals(200, status(api, "GET", "/health/ready"));
            });
            serve(
                    extensions("ldap", installed),
                    Map.of("LEGIO_HTTP_TOKEN", TOKEN),
                    api -> assertEquals(200, status(api, "GET", "/members", "Authorization", "Bearer " + TOKEN)));
        }
        assertEquals(2, failing.closed, "closed once each time it failed");
        assertEquals("2", legio.<String, String>map("prices").get("bread"));
    }

    @Test
    void theOthersStillStartWhenOneIsLeftOut() throws Exception {
        var good = signsIn("ldap", "Person alice", reader("alice"));
        serve(
                extensions("missing,ldap", good),
                Map.of(),
                api -> assertEquals(200, status(api, "GET", "/maps/prices/bread", "Authorization", "Person alice")));
        assertEquals(1, good.closed);
    }

    @Test
    void aMalformedListIsAMistakeInTheSettings() {
        for (String names : List.of("LDAP", "ldap,", "a b", "ldap,ldap", "trusted", "ldap:1")) {
            var refused = assertThrows(IllegalArgumentException.class, () -> extensions(names));
            assertTrue(refused.getMessage().startsWith("LEGIO_EXTENSIONS"), refused.getMessage());
        }
    }
}

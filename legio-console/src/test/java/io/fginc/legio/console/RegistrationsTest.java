package io.fginc.legio.console;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.fginc.legio.ClusterJobs.State;
import io.fginc.legio.JobDefinition;
import io.fginc.legio.LegioConfig;
import io.fginc.legio.LegioNode;
import io.fginc.legio.LinkCutter;
import io.fginc.legio.TestPorts;
import io.fginc.legio.api.Schedule;
import java.net.InetSocketAddress;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.function.BooleanSupplier;
import org.junit.jupiter.api.Assumptions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/** The jobs of the cluster on the console's page: its routes, and its tab during a network cut. */
class RegistrationsTest {

    /** Holds the running step until the end of the test. */
    private static final CountDownLatch GATE = new CountDownLatch(1);

    @TempDir
    Path dir;

    @Test
    void thePageFollowsTheJobsThroughANetworkCut() throws Exception {
        int[] ports = TestPorts.free(2);
        String cluster = "jobs-web-" + UUID.randomUUID();
        LinkCutter links = new LinkCutter();
        try (LegioNode west = start(cluster, links, "west", ports[0], ports[0]);
                LegioNode east = start(cluster, links, "east", ports[1], ports[0]);
                var web = WebConsole.start(west, new InetSocketAddress("127.0.0.1", 0), () -> {})) {
            await(() -> west.members().size() == 2 && east.isReady());
            JobDefinition held = JobDefinition.of(ctx -> 1, (ctx, one) -> {
                GATE.await();
                return one;
            });
            west.jobs().submitDetached("cloture", held);
            east.jobs().submitDetached("lisible", held.readableBy("west"));
            east.jobs().submitDetached("cache", held);
            west.jobs().schedule("purge", "0 3 1 1 *", ctx -> null);
            var hour = Duration.ofHours(1);
            west.jobs().schedule("cours", Schedule.fixedRate(hour, Duration.ofSeconds(90)), ctx -> null);
            west.jobs().schedule("tri", Schedule.fixedDelay(hour, Duration.ofMinutes(5)), ctx -> null);
            west.jobs().service("veille", ctx -> {
                GATE.await();
                return null;
            });
            await(() -> west.jobs().status("cloture").completedSteps() == 1
                    && west.jobs().status("lisible").completedSteps() == 1);

            assertEquals(401, send(web, Registrations.LIST, null, null).statusCode());
            String list = send(web, Registrations.LIST, web.token(), null).body();
            assertTrue(list.startsWith("{\"member\":\"west\",\"jobs\":[{\"id\":\"cloture\",\"kind\":\"JOB\""), list);
            assertTrue(
                    list.contains("\"id\":\"purge\",\"kind\":\"CRON\"") && list.contains("\"cron\":\"0 3 1 1 *\""),
                    list);
            assertTrue(!list.contains("cache"), list);
            assertEquals(405, send(web, Registrations.CANCEL, web.token(), null).statusCode());
            var denied = send(web, Registrations.CANCEL, web.token(), "id=lisible");
            assertEquals(403, denied.statusCode(), denied.body());
            assertEquals(
                    400,
                    send(web, Registrations.CANCEL, web.token(), "id=veille").statusCode());
            assertEquals(
                    200, send(web, Registrations.CANCEL, web.token(), "id=tri").statusCode());
            assertEquals(State.CANCELLED, east.jobs().status("tri").state());

            var executable = HeadlessBrowser.find();
            Assumptions.assumeTrue(executable.isPresent(), "Headless browser unavailable");
            try (var browser = HeadlessBrowser.start(executable.get(), Files.createTempDirectory(dir, "profile"))) {
                browser.navigate(web.url());
                browser.navigate("about:blank");
                browser.navigate(web.url().replaceFirst("\\?token=.*", "") + "#jobs");
                String panel = "(document.querySelector('aside.side')?.innerText ?? '')";
                String view = "document.querySelector('#view').innerText";
                expect(browser, view + ".includes('1 étape sur 2') && " + view + ".includes('0 3 1 1 * (UTC)')");
                expect(browser, view + ".includes('période de 1 min 30 s') && " + view + ".includes('pause de 5 min')");
                browser.eval(
                        "[...document.querySelectorAll('#view button.name')].find(b => b.innerText === 'cloture').click()");
                expect(browser, panel + ".includes('1 sur 2') && !" + button("Annuler le calcul") + ".disabled");
                shot(browser, "jobs-0");

                links.cut(west.localMember(), east.localMember());
                await(() -> west.jobs().status("cloture").state() == State.SUSPENDED);
                expect(
                        browser,
                        view + ".includes('Ce côté voit 1 membre de données sur 2. Manquent : ') && " + panel
                                + ".includes('suspendu') && " + button("Annuler le calcul") + ".disabled && "
                                + button("Supprimer") + ".disabled");
                shot(browser, "jobs-1");
                var refused = send(web, Registrations.REMOVE, web.token(), "id=cloture");
                assertEquals(503, refused.statusCode(), refused.body());

                links.heal();
                await(() -> west.jobs().status("cloture").state() == State.RUNNING);
                expect(browser, "!" + view + ".includes('suspendu') && !" + button("Annuler le calcul") + ".disabled");
                browser.eval("(() => { window.confirm = () => true; " + button("Annuler le calcul") + ".click(); })()");
                expect(browser, panel + ".includes('annulé') && !" + button("Annuler le calcul"));
                assertEquals(State.CANCELLED, west.jobs().status("cloture").state());
                expect(browser, "!" + button("Supprimer") + ".disabled");
                browser.eval(button("Supprimer") + ".click()");
                expect(browser, "!document.querySelector('aside.side') && !" + view + ".includes('cloture')");
                shot(browser, "jobs-2");
            }
        } finally {
            GATE.countDown();
        }
    }

    private static String button(String text) {
        return "[...document.querySelectorAll('aside.side button')].find(b => b.innerText === '" + text + "')";
    }

    private static void expect(HeadlessBrowser browser, String condition) throws Exception {
        browser.await("(() => { try { return !!(" + condition + "); } catch { return false; } })()", "true"::equals);
    }

    private static void shot(HeadlessBrowser browser, String name) throws Exception {
        String shots = System.getenv("LEGIO_TEST_SCREENSHOTS");
        if (shots != null) {
            Files.write(Files.createDirectories(Path.of(shots)).resolve(name + ".png"), browser.screenshot());
        }
    }

    private static void await(BooleanSupplier condition) throws InterruptedException {
        long deadline = System.nanoTime() + 60_000_000_000L;
        while (!condition.getAsBoolean()) {
            assertTrue(System.nanoTime() < deadline, "timed out");
            Thread.sleep(50);
        }
    }

    /** A GET, or a POST of {@code form}. */
    private static HttpResponse<String> send(WebConsole web, String path, String token, String form) throws Exception {
        var request = HttpRequest.newBuilder(URI.create(web.url()).resolve(path));
        if (token != null) request.header(WebConsole.TOKEN_HEADER, token);
        if (form != null) request.POST(HttpRequest.BodyPublishers.ofString(form));
        try (HttpClient http = HttpClient.newHttpClient()) {
            return http.send(request.build(), HttpResponse.BodyHandlers.ofString());
        }
    }

    private static LegioNode start(String cluster, LinkCutter links, String id, int port, int seed) {
        return LegioNode.start(LegioConfig.builder()
                .service(io.fginc.legio.dataset.api.Datasets.SERVICE)
                .clusterName(cluster)
                .nodeId(id)
                .persistIdentity(false)
                .bindAddress("127.0.0.1")
                .publicAddress("127.0.0.1")
                .multicast(false)
                .banner(false)
                .port(port)
                .portAutoIncrement(false)
                .seeds("127.0.0.1:" + seed)
                .partitionCount(7)
                .probeInterval(Duration.ofMillis(300))
                .probeTimeout(Duration.ofMillis(200))
                .suspicionTimeout(Duration.ofSeconds(1))
                .transportFactory(links)
                .build());
    }
}

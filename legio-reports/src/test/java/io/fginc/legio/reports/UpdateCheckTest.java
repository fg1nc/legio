package io.fginc.legio.reports;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.sun.net.httpserver.HttpServer;
import java.io.IOException;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.attribute.FileTime;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeoutException;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class UpdateCheckTest {

    @TempDir
    Path home;

    private final List<String> agents = new CopyOnWriteArrayList<>();
    private volatile String index = index("0.9.0", "0.10.0");
    private volatile int status = 200;
    private volatile CountDownLatch answer = new CountDownLatch(0);
    private HttpServer repository;
    private Path state;
    private UpdateCheck check;

    @BeforeEach
    void serve() throws IOException {
        repository = HttpServer.create(new InetSocketAddress(InetAddress.getLoopbackAddress(), 0), 0);
        repository.createContext("/", exchange -> {
            agents.add(exchange.getRequestHeaders().getFirst("User-Agent"));
            try {
                answer.await();
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
            byte[] body = index.getBytes(StandardCharsets.UTF_8);
            exchange.sendResponseHeaders(status, body.length);
            exchange.getResponseBody().write(body);
            exchange.close();
        });
        repository.start();
        state = home.resolve("state");
        check = new UpdateCheck(uri(repository.getAddress().getPort()), state);
    }

    @AfterEach
    void stop() {
        repository.stop(0);
    }

    @Test
    void onlyANewerFinalVersionIsReported() throws Exception {
        assertEquals(Optional.of("0.10.0"), check.newerThan("0.9.0"));
        assertEquals(Optional.of("0.10.0"), check.newerThan("0.10.0-RC2"), "the final version follows its candidates");
        assertEquals(Optional.empty(), check.newerThan("0.10.0"));
        assertEquals(Optional.empty(), check.newerThan("0.11.0-RC1"));
    }

    @Test
    void theHighestVersionWinsWhateverTheOrderAndCandidatesAreLeftOut() {
        assertEquals(
                "0.10.1",
                UpdateCheck.published(index("0.10.1", "0.9.0", "0.10.0", "0.11.0-RC1", "1.0.0-SNAPSHOT", "\u001b[31m"))
                        .orElseThrow()
                        .toString());
        assertEquals(Optional.empty(), UpdateCheck.published("<html>Sign in to this network</html>"));
    }

    @Test
    void aDevelopmentBuildNeverAsks() throws Exception {
        assertEquals(Optional.empty(), check.newerThan("dev"));
        assertEquals(Optional.empty(), check.newerThan("0.9.0-SNAPSHOT"));
        assertEquals(List.of(), agents);
        assertFalse(Files.exists(state));
    }

    @Test
    void theRepositoryIsAskedOnceADayWithoutAnyDetail() throws Exception {
        check.newerThan("0.9.0");
        index = index("0.11.0");
        assertEquals(Optional.of("0.10.0"), check.newerThan("0.9.0"), "from the file");
        assertEquals(List.of("legio"), agents);

        age(Duration.ofHours(25));
        assertEquals(Optional.of("0.11.0"), check.newerThan("0.9.0"));
        // A clock set back does not silence the check until it catches up.
        age(Duration.ofDays(-30));
        check.newerThan("0.9.0");
        assertEquals(3, agents.size());
    }

    @Test
    void aFailureKeepsTheLastAnswerAndWaitsForTheNextDay() throws Exception {
        check.newerThan("0.9.0");
        age(Duration.ofDays(2));
        status = 503;
        assertThrows(IOException.class, () -> check.newerThan("0.9.0"));
        assertEquals(Optional.of("0.10.0"), check.newerThan("0.9.0"));
        assertEquals(2, agents.size());
    }

    @Test
    void aRepositoryThatNeverAnswersIsGivenUp() {
        answer = new CountDownLatch(1);
        try {
            assertThrows(TimeoutException.class, () -> check.newerThan("0.9.0"));
        } finally {
            answer.countDown();
        }
    }

    @Test
    void withoutAWritableHomeEachStartAsks() throws Exception {
        var homeless = new UpdateCheck(uri(repository.getAddress().getPort()), home.resolve("missing/state"));
        assertEquals(Optional.of("0.10.0"), homeless.newerThan("0.9.0"));
        assertEquals(Optional.of("0.10.0"), homeless.newerThan("0.9.0"));
        assertEquals(2, agents.size());
    }

    @Test
    void theVariableWinsOverTheDefaultOfTheLauncher() {
        assertTrue(UpdateCheck.enabled(Map.of(), true));
        assertFalse(UpdateCheck.enabled(Map.of(UpdateCheck.VARIABLE, " "), false));
        assertFalse(UpdateCheck.enabled(Map.of(UpdateCheck.VARIABLE, "false"), true));
        assertTrue(UpdateCheck.enabled(Map.of(UpdateCheck.VARIABLE, "TRUE"), false));
        var e = assertThrows(
                IllegalArgumentException.class, () -> UpdateCheck.enabled(Map.of(UpdateCheck.VARIABLE, "no"), true));
        assertTrue(e.getMessage().contains(UpdateCheck.VARIABLE), e.getMessage());
    }

    @Test
    void theNoticeNamesBothVersionsAndTheRelease() {
        assertEquals(
                "A new version of Legio is available: 0.11.0 (you have 0.10.0)."
                        + " https://github.com/fg1nc/legio/releases/tag/v0.11.0",
                UpdateCheck.message("0.10.0", "0.11.0"));
    }

    private void age(Duration age) throws IOException {
        Files.setLastModifiedTime(state, FileTime.from(Instant.now().minus(age)));
    }

    private static URI uri(int port) {
        return URI.create("http://" + InetAddress.getLoopbackAddress().getHostAddress() + ":" + port + "/");
    }

    private static String index(String... versions) {
        return "<metadata><versioning><latest>9.9.9</latest><versions><version>"
                + String.join("</version>\n<version>", versions) + "</version></versions></versioning></metadata>";
    }
}

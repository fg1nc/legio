package io.fginc.legio.console;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;
import io.fginc.legio.LegioConfig;
import io.fginc.legio.LegioNode;
import io.fginc.legio.TestPorts;
import io.fginc.legio.cli.Cli;
import io.fginc.legio.cli.ExitCode;
import io.fginc.legio.files.api.LegioFiles;
import io.fginc.legio.server.HttpApi;
import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.PrintStream;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;
import org.slf4j.LoggerFactory;

/** Integration checks on a disposable node with its own data directory. */
@Timeout(30)
class DownloadIntegrityTest {
    @TempDir
    Path temp;

    private LegioNode node;
    private HttpApi api;
    private Runnable restore = () -> {};

    @BeforeEach
    void start() throws Exception {
        node = LegioNode.start(LegioConfig.builder()
                .service(io.fginc.legio.files.api.LegioFiles.SERVICE)
                .clusterName("download-" + UUID.randomUUID())
                .dataDir(temp.resolve("node"))
                .fileStorage(LegioConfig.FileStorage.DISK)
                .fileStorageScrubRate(0)
                .bindAddress("127.0.0.1")
                .publicAddress("127.0.0.1")
                .port(TestPorts.one())
                .multicast(false)
                .persistIdentity(false)
                .banner(false)
                .build());
        api = HttpApi.local(node);
    }

    @AfterEach
    void stop() throws Exception {
        restore.run();
        if (api != null) api.close();
        if (node != null) node.close();
    }

    private record Run(ExitCode status, String out, String err) {}

    private Run run(String... args) {
        var out = new ByteArrayOutputStream();
        var err = new ByteArrayOutputStream();
        var cli = new Cli(
                Map.of("LEGIO_SERVER", "http://127.0.0.1:" + api.port()),
                new ByteArrayInputStream(new byte[0]),
                new PrintStream(out, true, StandardCharsets.UTF_8),
                new PrintStream(err, true, StandardCharsets.UTF_8));
        return new Run(cli.run(args), out.toString(StandardCharsets.UTF_8), err.toString(StandardCharsets.UTF_8));
    }

    @Test
    void failedReadMustPreserveLocalCopy() throws Exception {
        loseLastBlock("docs");
        var target = temp.resolve("saved");
        Files.writeString(target, "previous");
        var result = run("download", "archive", target.toString(), "--tree", "docs", "--json");
        assertEquals(ExitCode.SERVER, result.status(), result::toString);
        assertEquals("previous", Files.readString(target));
    }

    @Test
    void embeddedDownloadKeepsTheLocalCopyWhenABlockIsLost() throws Exception {
        loseLastBlock("docs");
        var target = temp.resolve("saved");
        Files.writeString(target, "previous");
        assertThrows(
                IOException.class,
                () -> io.fginc.legio.operations.FileAccess.on(new EmbeddedClient(node).services())
                        .files("docs")
                        .download("archive", target));
        assertEquals("previous", Files.readString(target));
        try (var left = Files.list(temp)) {
            assertEquals(
                    List.of(),
                    left.filter(p -> p.getFileName().toString().endsWith(".part"))
                            .toList());
        }
    }

    @Test
    void clientCancellingADownloadIsNotLoggedAsAServerFailure() throws Exception {
        byte[] source = new byte[16 * 1024 * 1024];
        LegioFiles.on(node, "docs").write("big", new ByteArrayInputStream(source));
        var events = captureFilesApiLogs();
        try (var socket = new Socket("127.0.0.1", api.port())) {
            socket.getOutputStream()
                    .write(("GET /api/files/docs/download?path=big HTTP/1.1\r\nHost: 127.0.0.1:" + api.port()
                                    + "\r\n\r\n")
                            .getBytes(StandardCharsets.US_ASCII));
            assertEquals('H', socket.getInputStream().read()); // the response has started
            socket.setSoLinger(true, 0); // the close resets the connection, as a cancelled download
        }
        var event = awaitFirst(events);
        assertEquals(Level.DEBUG, event.getLevel(), event::toString);
        assertNull(event.getThrowableProxy(), "no stack trace");
    }

    @Test
    void lostBlockIsStillLoggedAsAWarning() throws Exception {
        loseLastBlock("docs");
        var events = captureFilesApiLogs();
        var uri = URI.create("http://127.0.0.1:" + api.port() + "/api/files/docs/download?path=archive");
        try (var client = HttpClient.newHttpClient()) {
            var response = client.send(HttpRequest.newBuilder(uri).build(), HttpResponse.BodyHandlers.ofInputStream());
            try (var body = response.body()) {
                assertThrows(IOException.class, () -> body.transferTo(java.io.OutputStream.nullOutputStream()));
            }
        }
        var event = awaitFirst(events);
        assertEquals(Level.WARN, event.getLevel(), event::toString);
        assertNotNull(event.getThrowableProxy());
    }

    /** Records every event of the server's file API, debug included, until the test ends. */
    private ListAppender<ILoggingEvent> captureFilesApiLogs() {
        var logger = (Logger) LoggerFactory.getLogger("io.fginc.legio.server.FilesApi");
        var appender = new ListAppender<ILoggingEvent>();
        appender.start();
        Level level = logger.getLevel();
        logger.setLevel(Level.DEBUG);
        logger.addAppender(appender);
        restore = () -> {
            logger.detachAppender(appender);
            logger.setLevel(level);
        };
        return appender;
    }

    private static ILoggingEvent awaitFirst(ListAppender<ILoggingEvent> events) throws InterruptedException {
        long deadline = System.nanoTime() + Duration.ofSeconds(20).toNanos();
        while (events.list.isEmpty() && System.nanoTime() < deadline) Thread.sleep(20);
        assertFalse(events.list.isEmpty(), "the request is logged");
        return events.list.getFirst();
    }

    private void loseLastBlock(String tree) throws IOException {
        byte[] source = new byte[5 * 1024 * 1024];
        new java.util.Random(1).nextBytes(source);
        var files = LegioFiles.on(node, tree);
        files.write("archive", new ByteArrayInputStream(source));
        try (var blocks = Files.walk(temp.resolve("node/blocks"))) {
            var last = blocks.filter(Files::isRegularFile)
                    .filter(p -> p.getParent().getFileName().toString().matches("[0-9]+"))
                    .filter(p -> p.toFile().length() < 2 * 1024 * 1024)
                    .toList();
            assertEquals(1, last.size());
            Files.delete(last.getFirst());
        }
    }

    @Test
    void localPageMustSignalAnIncompleteBody() throws Exception {
        loseLastBlock(System.getenv().getOrDefault("LEGIO_FILE_TREE", "demo"));
        try (var page = WebConsole.start(node, new InetSocketAddress("127.0.0.1", 0), () -> {});
                var client = HttpClient.newHttpClient()) {
            var request = HttpRequest.newBuilder(URI.create(page.url()).resolve("/api/files/content?path=archive"))
                    .header(WebConsole.TOKEN_HEADER, page.token())
                    .timeout(Duration.ofSeconds(15))
                    .build();
            var response = client.send(request, HttpResponse.BodyHandlers.ofInputStream());
            try (var body = response.body()) {
                assertEquals(200, response.statusCode());
                assertEquals(
                        5L << 20,
                        response.headers().firstValueAsLong("Content-Length").orElse(-1));
                assertThrows(IOException.class, () -> body.transferTo(java.io.OutputStream.nullOutputStream()));
            }
        }
    }

    @Test
    void replacementWhileReadingKeepsTheOriginalLengthAndBytes() throws Exception {
        byte[] source = new byte[5 * 1024 * 1024];
        new java.util.Random(2).nextBytes(source);
        var files = LegioFiles.on(node, "docs");
        files.write("archive", new ByteArrayInputStream(source));
        var uri = URI.create("http://127.0.0.1:" + api.port() + "/api/files/docs/download?path=archive");
        try (var client = HttpClient.newHttpClient()) {
            var head = client.send(HttpRequest.newBuilder(uri).HEAD().build(), HttpResponse.BodyHandlers.ofByteArray());
            assertEquals(200, head.statusCode());
            assertEquals(
                    source.length,
                    head.headers().firstValueAsLong("Content-Length").orElse(-1));
            assertEquals(0, head.body().length);

            var get = client.send(HttpRequest.newBuilder(uri).build(), HttpResponse.BodyHandlers.ofInputStream());
            try (var body = get.body()) {
                assertEquals(200, get.statusCode());
                files.write("archive", InputStream.nullInputStream());
                assertEquals(
                        source.length,
                        get.headers().firstValueAsLong("Content-Length").orElse(-1));
                assertArrayEquals(source, body.readAllBytes());
                assertEquals(0, files.size("archive"));
            }
        }
    }

    @Test
    void closingTheNioFileSystemDoesNotDisableDownloads() throws Exception {
        byte[] source = {1, 2, 3};
        LegioFiles.on(node, "docs").write("archive", new ByteArrayInputStream(source));
        LegioFiles.fileSystem(node).close();
        var target = temp.resolve("saved");
        var result = run("download", "archive", target.toString(), "--tree", "docs", "--json");
        assertEquals(ExitCode.OK, result.status(), result::toString);
        assertArrayEquals(source, Files.readAllBytes(target));
    }

    @Test
    void emptyFileReplacesThePreviousCopy() throws Exception {
        LegioFiles.on(node, "docs").write("empty", InputStream.nullInputStream());
        var target = temp.resolve("saved");
        Files.writeString(target, "previous");
        var result = run("download", "empty", target.toString(), "--tree", "docs", "--json");
        assertEquals(ExitCode.OK, result.status(), result::toString);
        assertEquals("{\"bytes\":0}\n", result.out());
        assertEquals(0, Files.size(target));
    }
}

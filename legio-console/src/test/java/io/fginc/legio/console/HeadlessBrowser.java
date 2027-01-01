package io.fginc.legio.console;

import java.io.File;
import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.net.http.WebSocket;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Base64;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Predicate;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Stream;

/**
 * A Chromium-family browser (Chrome, Chromium, Edge) without a window, driven through the DevTools
 * protocol over a WebSocket of the JDK's HTTP client: the page runs as in a user's browser, with
 * its scripts and its event stream, and the test reads the DOM. No dependency, nothing downloaded:
 * the browser installed on the machine, found by {@link #find()} or named by the
 * {@value #BROWSER_VARIABLE} variable.
 */
final class HeadlessBrowser implements AutoCloseable {

    /** The variable naming the browser's executable, when it is not at a usual place. */
    static final String BROWSER_VARIABLE = "LEGIO_TEST_BROWSER";

    private static final Duration TIMEOUT = Duration.ofSeconds(30);
    private static final Pattern ID = Pattern.compile("^\\{\"id\":(\\d+)");

    private final Process process;
    private final WebSocket socket;
    private final AtomicInteger ids = new AtomicInteger();
    private final Map<Integer, CompletableFuture<String>> pending = new ConcurrentHashMap<>();

    private HeadlessBrowser(Process process, WebSocket socket) {
        this.process = process;
        this.socket = socket;
    }

    /** The browser's executable: {@value #BROWSER_VARIABLE}, else a usual place or name on the PATH. */
    static Optional<Path> find() {
        String named = System.getenv(BROWSER_VARIABLE);
        if (named != null && !named.isBlank()) return Optional.of(Path.of(named));
        List<Path> candidates = new ArrayList<>(List.of(
                Path.of("C:\\Program Files (x86)\\Microsoft\\Edge\\Application\\msedge.exe"),
                Path.of("C:\\Program Files\\Microsoft\\Edge\\Application\\msedge.exe"),
                Path.of("C:\\Program Files\\Google\\Chrome\\Application\\chrome.exe"),
                Path.of("/Applications/Google Chrome.app/Contents/MacOS/Google Chrome"),
                Path.of("/Applications/Chromium.app/Contents/MacOS/Chromium"),
                Path.of("/Applications/Microsoft Edge.app/Contents/MacOS/Microsoft Edge")));
        String path = System.getenv("PATH");
        if (path != null) {
            for (String dir : path.split(File.pathSeparator)) {
                for (String name : List.of(
                        "chromium", "chromium-browser", "google-chrome", "google-chrome-stable", "microsoft-edge")) {
                    candidates.add(Path.of(dir, name));
                }
            }
        }
        var found = candidates.stream().filter(Files::isExecutable).findFirst();
        if (found.isEmpty() && Boolean.parseBoolean(System.getenv("CI"))) {
            throw new AssertionError(
                    "Browser required in CI. Install Chrome, Chromium or Edge, or set " + BROWSER_VARIABLE);
        }
        return found;
    }

    /** Starts {@code executable} headless, its profile in {@code profile}, on a blank page. */
    static HeadlessBrowser start(Path executable, Path profile) throws IOException, InterruptedException {
        Process process = new ProcessBuilder(
                        executable.toString(),
                        "--headless=new",
                        "--remote-debugging-port=0",
                        "--remote-allow-origins=*",
                        "--user-data-dir=" + profile.toAbsolutePath(),
                        "--no-first-run",
                        "--no-default-browser-check",
                        "--disable-gpu",
                        "--disable-extensions",
                        "--no-sandbox", // as root in a container
                        "--window-size=1400,1000",
                        "about:blank")
                .redirectErrorStream(true)
                .redirectOutput(
                        profile.resolveSibling(profile.getFileName() + ".log").toFile())
                .start();
        try {
            // The browser writes its DevTools port in the profile once it listens.
            Path portFile = profile.resolve("DevToolsActivePort");
            long deadline = System.nanoTime() + TIMEOUT.toNanos();
            while (!Files.exists(portFile) || Files.readAllLines(portFile).isEmpty()) {
                if (!process.isAlive() || System.nanoTime() > deadline) {
                    throw new IOException("The browser did not start: " + executable);
                }
                Thread.sleep(50);
            }
            int port = Integer.parseInt(Files.readAllLines(portFile).getFirst().strip());
            HttpClient http = HttpClient.newHttpClient();
            String targets = http.send(
                            HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + port + "/json/list"))
                                    .build(),
                            HttpResponse.BodyHandlers.ofString())
                    .body();
            Matcher page = Pattern.compile("\"type\": ?\"page\"[^}]*?\"webSocketDebuggerUrl\": ?\"([^\"]+)\"")
                    .matcher(targets);
            if (!page.find()) throw new IOException("No page in the browser: " + targets);
            HeadlessBrowser[] browser = new HeadlessBrowser[1];
            WebSocket socket = http.newWebSocketBuilder()
                    .buildAsync(URI.create(page.group(1)), new WebSocket.Listener() {
                        private final StringBuilder message = new StringBuilder();

                        @Override
                        public CompletionStage<?> onText(WebSocket ws, CharSequence data, boolean last) {
                            message.append(data);
                            if (last) {
                                browser[0].received(message.toString());
                                message.setLength(0);
                            }
                            ws.request(1);
                            return null;
                        }
                    })
                    .get(TIMEOUT.toSeconds(), TimeUnit.SECONDS);
            browser[0] = new HeadlessBrowser(process, socket);
            browser[0].call(
                    "Emulation.setDeviceMetricsOverride",
                    "{\"width\":1400,\"height\":1000,\"deviceScaleFactor\":1,\"mobile\":false}");
            return browser[0];
        } catch (IOException | InterruptedException | RuntimeException e) {
            stop(process);
            throw e;
        } catch (Exception e) {
            stop(process);
            throw new IOException(e);
        }
    }

    private void received(String message) {
        Matcher id = ID.matcher(message);
        if (id.find()) {
            CompletableFuture<String> answer = pending.remove(Integer.parseInt(id.group(1)));
            if (answer != null) answer.complete(message);
        }
    }

    /** Sends a DevTools command and waits for its answer, the whole JSON message. */
    String call(String method, String params) {
        int id = ids.incrementAndGet();
        CompletableFuture<String> answer = new CompletableFuture<>();
        pending.put(id, answer);
        socket.sendText("{\"id\":" + id + ",\"method\":\"" + method + "\",\"params\":" + params + "}", true);
        String message = answer.orTimeout(TIMEOUT.toSeconds(), TimeUnit.SECONDS).join();
        if (message.contains("\"error\":{")) throw new IllegalStateException(method + " failed: " + message);
        return message;
    }

    /**
     * Opens {@code url} and returns once its document is loaded: the call to {@code Page.navigate}
     * returns earlier, while the previous document may still be the one evaluated.
     */
    void navigate(String url) throws InterruptedException {
        // The console trades the URL's token for a session cookie: the address bar loses it.
        navigate(url, url.replaceFirst("\\?token=[^#]*", ""));
    }

    /** Opens the launcher's file or a link and waits for the final, token-free address. */
    void navigate(String url, String shown) throws InterruptedException {
        call("Page.navigate", "{\"url\":" + quote(url) + "}");
        await("location.href === " + quote(shown) + " && document.readyState === 'complete'", "true"::equals);
    }

    /**
     * Evaluates {@code expression} in the page, promises awaited, and returns its value as text
     * ({@code String(value)}); an exception thrown there fails the call.
     */
    String eval(String expression) {
        String message = call(
                "Runtime.evaluate",
                "{\"expression\":" + quote("(async () => String(await (" + expression + ")))()")
                        + ",\"awaitPromise\":true,\"returnByValue\":true}");
        if (message.contains("\"exceptionDetails\"")) {
            throw new IllegalStateException("The page threw: " + message);
        }
        int start = message.indexOf("\"value\":\"");
        if (start < 0) throw new IllegalStateException("No value: " + message);
        return unquote(message, start + "\"value\":".length());
    }

    /**
     * Evaluates {@code expression} until {@code done} accepts its value; that value. A navigation
     * under way may interrupt an evaluation, which is then repeated in the next document.
     */
    String await(String expression, Predicate<String> done) throws InterruptedException {
        long deadline = System.nanoTime() + TIMEOUT.toNanos();
        String value = evalUnlessNavigating(expression);
        while (value == null || !done.test(value)) {
            if (System.nanoTime() > deadline) {
                throw new AssertionError("Timed out waiting on " + expression + ", last value: " + value + "\npage: "
                        + eval("document.body.innerText"));
            }
            Thread.sleep(100);
            value = evalUnlessNavigating(expression);
        }
        return value;
    }

    /** The value of {@code expression}, or null when the page navigated away meanwhile. */
    private String evalUnlessNavigating(String expression) {
        try {
            return eval(expression);
        } catch (IllegalStateException e) {
            String message = String.valueOf(e.getMessage());
            if (message.contains("Inspected target navigated or closed")
                    || message.contains("Execution context was destroyed")) return null;
            throw e;
        }
    }

    /** A PNG of the page as it is shown. */
    byte[] screenshot() {
        String message = call("Page.captureScreenshot", "{\"format\":\"png\"}");
        int start = message.indexOf("\"data\":\"");
        return Base64.getDecoder().decode(unquote(message, start + "\"data\":".length()));
    }

    @Override
    public void close() {
        socket.abort();
        stop(process);
    }

    private static void stop(Process process) {
        Stream.concat(process.descendants(), Stream.of(process.toHandle())).forEach(ProcessHandle::destroy);
        try {
            if (!process.waitFor(10, TimeUnit.SECONDS))
                process.destroyForcibly().waitFor(10, TimeUnit.SECONDS);
            // The profile is a @TempDir: its files must be closed before JUnit deletes it.
            Thread.sleep(500);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    /** {@code text} as a JSON string. */
    static String quote(String text) {
        StringBuilder out = new StringBuilder("\"");
        for (int i = 0; i < text.length(); i++) {
            char c = text.charAt(i);
            switch (c) {
                case '"' -> out.append("\\\"");
                case '\\' -> out.append("\\\\");
                case '\n' -> out.append("\\n");
                case '\r' -> out.append("\\r");
                case '\t' -> out.append("\\t");
                default -> {
                    if (c < 0x20) out.append(String.format("\\u%04x", (int) c));
                    else out.append(c);
                }
            }
        }
        return out.append('"').toString();
    }

    /** The JSON string that starts at {@code json[start]}, its opening quote, decoded. */
    static String unquote(String json, int start) {
        StringBuilder out = new StringBuilder();
        for (int i = start + 1; i < json.length(); i++) {
            char c = json.charAt(i);
            if (c == '"') return out.toString();
            if (c != '\\') {
                out.append(c);
                continue;
            }
            char e = json.charAt(++i);
            switch (e) {
                case 'n' -> out.append('\n');
                case 'r' -> out.append('\r');
                case 't' -> out.append('\t');
                case 'b' -> out.append('\b');
                case 'f' -> out.append('\f');
                case 'u' -> {
                    out.append((char) Integer.parseInt(json.substring(i + 1, i + 5), 16));
                    i += 4;
                }
                default -> out.append(e);
            }
        }
        throw new IllegalArgumentException("Unterminated string in " + json);
    }
}

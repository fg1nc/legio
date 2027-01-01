package io.fginc.legio.reports;

import io.fginc.legio.LegioConfig;
import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.net.http.HttpResponse.BodyHandlers;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.util.Comparator;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.function.Consumer;
import java.util.regex.Pattern;

/**
 * Tells that a newer final version of Legio is published. It reads the index of the public Maven
 * repository in the background, installs nothing and sends nothing about the member or its cluster.
 *
 * <p>The answer is kept in {@code ~/.legio_update_check} for a day, so a user account asks once a day
 * at most; where that file cannot be written, each start asks. A failure is only logged at DEBUG. A
 * development build, {@code dev} or {@code -SNAPSHOT}, never asks.
 */
public final class UpdateCheck {

    /** {@code true} or {@code false}; each launcher has its own default. */
    public static final String VARIABLE = "LEGIO_UPDATE_CHECK";

    private static final URI INDEX =
            URI.create("https://maven.getlegio.dev/io/fginc/legio/legio-server/maven-metadata.xml");
    private static final String RELEASE = "https://github.com/fg1nc/legio/releases/tag/v";
    private static final Duration TIMEOUT = Duration.ofSeconds(2);
    private static final Duration KEPT = Duration.ofDays(1);
    private static final long MAX_INDEX_BYTES = 1 << 20;
    private static final Pattern VERSION = Pattern.compile("(\\d{1,6})\\.(\\d{1,6})\\.(\\d{1,6})(-RC\\d{1,6})?");
    private static final Pattern INDEXED = Pattern.compile("<version>([^<]*)</version>");

    private static final System.Logger LOG = System.getLogger(UpdateCheck.class.getName());

    private final URI index;
    private final Path state;

    /** @param state the file that keeps the last answer; its modification time is that of the last request */
    UpdateCheck(URI index, Path state) {
        this.index = index;
        this.state = state;
    }

    /**
     * Whether {@link #VARIABLE} asks for the check.
     *
     * @throws IllegalArgumentException when it is neither {@code true} nor {@code false}
     */
    public static boolean enabled(Map<String, String> env, boolean byDefault) {
        String setting = env.get(VARIABLE);
        return setting == null || setting.isBlank() ? byDefault : LegioConfig.Builder.booleanOf(VARIABLE, setting);
    }

    /**
     * Returns at once. {@code notice} receives one line, from another thread, if a version newer than
     * {@code running} is published.
     */
    public static void start(String running, Consumer<String> notice) {
        var check = new UpdateCheck(INDEX, Path.of(System.getProperty("user.home"), ".legio_update_check"));
        Thread.ofVirtual().name("legio-update-check").start(() -> {
            try {
                check.newerThan(running).ifPresent(newer -> notice.accept(message(running, newer)));
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            } catch (IOException | ExecutionException | TimeoutException | RuntimeException e) {
                LOG.log(System.Logger.Level.DEBUG, "No update check: {0}", e.toString());
            }
        });
    }

    static String message(String running, String newer) {
        return "A new version of Legio is available: " + newer + " (you have " + running + "). " + RELEASE + newer;
    }

    /** The latest final version when it is newer than {@code running}. */
    Optional<String> newerThan(String running)
            throws IOException, InterruptedException, ExecutionException, TimeoutException {
        Optional<Version> current = Version.of(running);
        if (current.isEmpty()) return Optional.empty();
        return latest().filter(latest -> Version.ORDER.compare(latest, current.get()) > 0)
                .map(Version::toString);
    }

    private Optional<Version> latest() throws IOException, InterruptedException, ExecutionException, TimeoutException {
        Optional<Version> known = Optional.empty();
        if (Files.isRegularFile(state)) {
            known = Version.of(Files.readString(state).strip());
            Duration age = Duration.between(Files.getLastModifiedTime(state).toInstant(), Instant.now());
            if (!age.isNegative() && age.compareTo(KEPT) < 0) return known;
        }
        // Before the request: a machine without Internet access does not try again at each start.
        keep(known);
        Optional<Version> latest = published(read());
        keep(latest);
        return latest;
    }

    private void keep(Optional<Version> version) {
        try {
            Files.writeString(state, version.map(Version::toString).orElse(""));
        } catch (IOException e) {
            LOG.log(System.Logger.Level.DEBUG, "The update check is not kept: {0}", e.toString());
        }
    }

    private String read() throws IOException, InterruptedException, ExecutionException, TimeoutException {
        HttpClient client = HttpClient.newBuilder().connectTimeout(TIMEOUT).build();
        try {
            // Without this header, the client would send the version of Java.
            HttpRequest request =
                    HttpRequest.newBuilder(index).header("User-Agent", "legio").build();
            HttpResponse<String> response = client.sendAsync(
                            request, BodyHandlers.limiting(BodyHandlers.ofString(), MAX_INDEX_BYTES))
                    .get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
            if (response.statusCode() != 200) throw new IOException("status " + response.statusCode());
            return response.body();
        } finally {
            client.shutdownNow();
        }
    }

    /** The highest final version of a Maven index, whatever its order; candidates are left out. */
    static Optional<Version> published(String index) {
        return INDEXED.matcher(index)
                .results()
                .flatMap(version -> Version.of(version.group(1).strip()).stream())
                .filter(version -> !version.candidate())
                .max(Version.ORDER);
    }

    /** {@code major.minor.patch}, or a candidate of it, which comes before it. */
    record Version(int major, int minor, int patch, boolean candidate) {
        static final Comparator<Version> ORDER = Comparator.comparingInt(Version::major)
                .thenComparingInt(Version::minor)
                .thenComparingInt(Version::patch)
                .thenComparing(Version::candidate, Comparator.reverseOrder());

        /** Empty for any other form, such as {@code dev} or a {@code -SNAPSHOT}. */
        static Optional<Version> of(String text) {
            var parts = VERSION.matcher(text);
            if (!parts.matches()) return Optional.empty();
            return Optional.of(new Version(
                    Integer.parseInt(parts.group(1)),
                    Integer.parseInt(parts.group(2)),
                    Integer.parseInt(parts.group(3)),
                    parts.group(4) != null));
        }

        @Override
        public String toString() {
            return major + "." + minor + "." + patch;
        }
    }
}

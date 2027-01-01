package io.fginc.legio.examples;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.AppenderBase;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;
import java.util.regex.Pattern;
import java.util.stream.Stream;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assumptions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;
import org.slf4j.LoggerFactory;

/**
 * Smoke test: runs every demo of {@link Demos#ALL}. A demo checks what it shows ({@link Expect}), so
 * an API change that breaks a demo, or a feature that stops doing what its demo says, fails the build.
 * What the demos show is read back from the logger {@link DemoOutput#LOGGER}.
 */
class DemosTest {

    private final Logger output = (Logger) LoggerFactory.getLogger(DemoOutput.LOGGER);

    private final Logger store = (Logger) LoggerFactory.getLogger("io.fginc.legio.persistence.DiskBlockStore");
    private final List<String> storeTrace = new CopyOnWriteArrayList<>();
    private final List<String> lines = new CopyOnWriteArrayList<>();
    private final AppenderBase<ILoggingEvent> capture = new AppenderBase<>() {
        @Override
        protected void append(ILoggingEvent event) {
            if (event.getLoggerName().equals(store.getName())) {
                storeTrace.add(event.getInstant() + " " + event.getFormattedMessage());
            } else {
                lines.add(event.getLevel() + " " + event.getFormattedMessage());
            }
        }
    };

    @BeforeEach
    void captureOutput() {
        capture.setContext(output.getLoggerContext());
        capture.start();
        output.addAppender(capture);
    }

    @AfterEach
    void stopCapture() {
        output.detachAppender(capture);
        capture.stop();
    }

    static List<Demo> demos() {
        return Demos.ALL;
    }

    @ParameterizedTest(name = "{0}")
    @MethodSource("demos")
    @Timeout(value = 2, unit = TimeUnit.MINUTES)
    void demoRuns(Demo demo) throws Exception {
        if (demo.name().equals("arrow")) {
            Assumptions.assumeTrue(
                    System.getenv("LEGIO_PYTHON") != null,
                    "Set LEGIO_PYTHON to CPython with pyarrow, pandas and numpy");
        }
        boolean disk = demo.name().equals("files-on-disk");
        Level previous = store.getLevel();
        try {
            if (disk) {
                store.addAppender(capture);
                store.setLevel(Level.DEBUG);
            }
            Demos.run(demo, new DemoOutput());
        } catch (Exception | AssertionError failure) {
            if (disk || demo.name().equals("listeners")) {
                String context = demo.name() + " SHA=" + System.getenv("GITHUB_SHA")
                        + ", " + System.getProperty("os.name") + " " + System.getProperty("os.arch")
                        + ", Java " + Runtime.version();
                if (disk) {
                    context += ", data seed 2026, block stores: " + storeTrace;
                }
                failure.addSuppressed(new IllegalStateException(context));
            }
            throw failure;
        } finally {
            if (disk) {
                store.setLevel(previous);
                store.detachAppender(capture);
            }
        }
        String shown = String.join("\n", lines);
        assertTrue(lines.getFirst().equals("INFO Demo " + demo.name() + ": " + demo.description()), shown);
        assertTrue(lines.stream().anyMatch(l -> l.startsWith("INFO ==> ")), "the demo shows its steps: " + shown);
        assertTrue(lines.getLast().matches("INFO Demo " + demo.name() + " done in [0-9.]+ s"), shown);
        assertTrue(lines.stream().allMatch(l -> l.startsWith("INFO ")), "the demo logs no warning: " + shown);
    }

    @Test
    void namesAreUniqueAndFound() {
        assertEquals(
                Demos.ALL.size(),
                new HashSet<>(Demos.ALL.stream().map(Demo::name).toList()).size());
        Demos.ALL.forEach(demo -> assertEquals(demo, Demos.find(demo.name()).orElseThrow()));
        assertTrue(Demos.find("no-such-demo").isEmpty());
    }

    @Test
    void theListNamesEveryDemoWithItsDescription() {
        Demos.list(new DemoOutput());
        assertTrue(lines.getFirst().contains("-Pdemo=<name>"), String.join("\n", lines));
        for (Demo demo : Demos.ALL) {
            assertTrue(
                    lines.stream().anyMatch(l -> l.contains(" " + demo.name() + " ") && l.endsWith(demo.description())),
                    demo.name() + " in " + lines);
        }
    }

    @Test
    void theListShowsEachThemeOnceInOrder() {
        Demos.list(new DemoOutput());
        var titles = Stream.of(DemoTheme.values()).map(DemoTheme::title).toList();
        assertEquals(
                titles,
                lines.stream()
                        .map(l -> l.replaceFirst("^INFO ", ""))
                        .filter(titles::contains)
                        .toList());
    }

    /** The same demos under the same themes, in the same order, in the catalogue as in the list. */
    @Test
    void theCatalogueFollowsTheList() throws Exception {
        var expected = new ArrayList<String>();
        for (DemoTheme theme : DemoTheme.values()) {
            expected.add(theme.frenchTitle());
            Demos.ALL.stream().filter(d -> d.theme() == theme).map(Demo::name).forEach(expected::add);
        }
        var page = Pattern.compile("^(?:### (.+)|\\| `([a-z0-9-]+)` \\|.*)$", Pattern.MULTILINE)
                .matcher(DemoCatalog.resource("demos.fr.md"))
                .results()
                .map(m -> m.group(1) != null ? m.group(1) : m.group(2))
                .toList();
        assertEquals(expected, page);
    }
}

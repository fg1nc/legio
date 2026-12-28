package io.fginc.legio.examples;

import java.util.Locale;
import java.util.Objects;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Where a demo writes what it shows: INFO records of the logger {@value #LOGGER}, one per line.
 * Logback renders them on standard output as plain lines ({@code legio-examples-logback.xml}), apart from
 * the nodes' logs (standard error, warnings only by default); the smoke test captures them.
 */
public final class DemoOutput {

    /** The logger of what the demos show. */
    public static final String LOGGER = "io.fginc.legio.examples";

    private final Logger log;

    /** Writes to the logger {@value #LOGGER}. */
    public DemoOutput() {
        this(LoggerFactory.getLogger(LOGGER));
    }

    DemoOutput(Logger log) {
        this.log = Objects.requireNonNull(log, "log");
    }

    /** Starts a step of the demo: a blank line, then {@code ==> text}. */
    public void step(String text) {
        log.info("");
        log.info("==> {}", text);
    }

    /** A blank line. */
    public void println() {
        log.info("");
    }

    /** One line (or several, separated by {@code \n}) of what the demo shows. */
    public void println(Object text) {
        log.info("{}", text);
    }

    /** {@link String#format} then {@link #println}; numbers in English form ({@code 1,000.5}), like the logs. */
    public void printf(String format, Object... args) {
        log.info("{}", String.format(Locale.ROOT, format, args));
    }

    /** An error line, with its level: {@code ERROR ...}. */
    public void error(String text) {
        log.error("{}", text);
    }
}

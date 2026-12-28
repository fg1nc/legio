package io.fginc.legio.console;

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.LoggerContext;
import ch.qos.logback.classic.encoder.PatternLayoutEncoder;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.classic.spi.IThrowableProxy;
import ch.qos.logback.core.AppenderBase;
import ch.qos.logback.core.FileAppender;
import java.nio.file.Path;
import org.slf4j.LoggerFactory;

/**
 * The console's logs, through Logback: every record from INFO up in a file, full lines without
 * colors; on the screen only warnings and errors by default, one short line each
 * ({@code WARN  Membership: member 10.0.0.7:5701 left}), through a {@link LineSink} that the
 * console switches to its line editor. {@link #showAll} makes the screen show INFO records too.
 */
final class ConsoleLogs extends AppenderBase<ILoggingEvent> {

    private static final String FILE_PATTERN = "%d{yyyy-MM-dd HH:mm:ss.SSS} %-5level [%thread] %logger - %msg%n";

    private final boolean color;
    private volatile LineSink sink;
    private volatile Level screenLevel = Level.WARN;

    private ConsoleLogs(LineSink sink, boolean color) {
        this.sink = sink;
        this.color = color;
    }

    /**
     * Replaces any Logback configuration: the root logger, at INFO, writes to {@code logFile}
     * (created with its directories, appended to) and to the returned screen appender.
     *
     * @param screen where screen lines go until {@link #setSink} says otherwise
     * @param color whether screen lines get ANSI colors
     */
    static ConsoleLogs install(Path logFile, LineSink screen, boolean color) {
        LoggerContext context = (LoggerContext) LoggerFactory.getILoggerFactory();
        context.reset();
        Logger root = context.getLogger(org.slf4j.Logger.ROOT_LOGGER_NAME);
        root.setLevel(Level.INFO);

        PatternLayoutEncoder encoder = new PatternLayoutEncoder();
        encoder.setContext(context);
        encoder.setPattern(FILE_PATTERN);
        encoder.start();
        FileAppender<ILoggingEvent> file = new FileAppender<>();
        file.setContext(context);
        file.setName("file");
        file.setFile(logFile.toAbsolutePath().toString());
        file.setEncoder(encoder);
        file.start();
        root.addAppender(file);

        ConsoleLogs logs = new ConsoleLogs(screen, color);
        logs.setContext(context);
        logs.setName("screen");
        logs.start();
        root.addAppender(logs);
        return logs;
    }

    /** Where screen lines go from now on. */
    void setSink(LineSink sink) {
        this.sink = sink;
    }

    /** Where screen lines go now. */
    LineSink sink() {
        return sink;
    }

    /** True: INFO records reach the screen too; false: warnings and errors only. */
    void showAll(boolean all) {
        screenLevel = all ? Level.INFO : Level.WARN;
    }

    /** Whether INFO records reach the screen. */
    boolean showsAll() {
        return screenLevel == Level.INFO;
    }

    @Override
    protected void append(ILoggingEvent event) {
        if (event.getLevel().isGreaterOrEqual(screenLevel)) {
            sink.println(shortLine(event));
        }
    }

    /** {@code LEVEL Logger: message (Exception: message)}, the logger's simple name only. */
    private String shortLine(ILoggingEvent event) {
        Level level = event.getLevel();
        String levelColor = level.isGreaterOrEqual(Level.ERROR)
                ? Colors.RED
                : level.isGreaterOrEqual(Level.WARN) ? Colors.YELLOW : null;
        String name = event.getLoggerName();
        StringBuilder line = new StringBuilder(120);
        String levelText = String.format("%-5s", level);
        line.append(levelColor == null ? levelText : Colors.style(levelColor, levelText, color))
                .append(' ')
                .append(Colors.style(Colors.CYAN, name.substring(name.lastIndexOf('.') + 1), color))
                .append(": ")
                .append(event.getFormattedMessage());
        IThrowableProxy thrown = event.getThrowableProxy();
        if (thrown != null) {
            String type = thrown.getClassName();
            line.append(" (").append(type.substring(type.lastIndexOf('.') + 1));
            if (thrown.getMessage() != null) {
                line.append(": ").append(thrown.getMessage());
            }
            line.append(')');
        }
        return line.toString();
    }
}

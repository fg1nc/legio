package io.fginc.legio.server;

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.classic.spi.ThrowableProxyUtil;
import ch.qos.logback.core.UnsynchronizedAppenderBase;
import com.sun.net.httpserver.HttpExchange;
import io.fginc.legio.reports.spi.LogText;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.regex.Pattern;
import org.slf4j.LoggerFactory;

/// Keeps only encoded data, never the application's log arguments or exceptions.
final class RecentLogs extends UnsynchronizedAppenderBase<ILoggingEvent> {
    private static final Pattern CONTROL = Pattern.compile("[\\p{Cc}\\p{Cf}\\p{Zl}\\p{Zp}]");

    private record Line(long id, long time, Level level, String domain, byte[] text) {}

    private static final class Buffer {
        final ArrayDeque<Line> lines = new ArrayDeque<>();
        final int budget;
        int available;

        Buffer(int budget) {
            this.budget = budget;
            available = budget;
        }

        void add(Line line) {
            while (available < line.text.length) available += lines.removeFirst().text.length;
            available -= line.text.length;
            lines.addLast(line);
        }

        long since() {
            return lines.isEmpty() ? 0 : lines.getFirst().time;
        }

        void collect(List<Line> result, long after, Level minimum, String domain) {
            int remaining = 100;
            var iterator = lines.descendingIterator();
            while (iterator.hasNext()) {
                Line line = iterator.next();
                if (line.id <= after) break;
                if (line.level.isGreaterOrEqual(minimum) && (domain == null || domain.equals(line.domain))) {
                    result.add(line);
                    if (--remaining == 0) break;
                }
            }
        }
    }

    private final Buffer recent;
    private final Buffer warnings;
    private long sequence;
    private final LogFiles files;
    private Line lastWarning;
    private long lastTime;
    private long repeats;

    RecentLogs(int bytes) {
        this(bytes, null);
    }

    RecentLogs(int bytes, LogFiles files) {
        this.files = files;
        warnings = new Buffer(bytes / 5);
        recent = new Buffer(bytes - warnings.budget);
    }

    static RecentLogs install(String value) {
        return install(value, null, null);
    }

    static RecentLogs install(String value, String directory, String fileBytes) {
        int bytes;
        try {
            bytes = value == null ? 5 * 1024 * 1024 : Integer.parseInt(value);
            if (bytes < 0) throw new NumberFormatException();
        } catch (NumberFormatException e) {
            throw new IllegalArgumentException("LEGIO_LOG_BUFFER must be a non-negative number of bytes");
        }
        LogFiles files = null;
        if (directory != null && !directory.isBlank()) {
            try {
                files = new LogFiles(
                        Path.of(directory), fileBytes == null ? 100L * 1024 * 1024 : Long.parseLong(fileBytes));
            } catch (IOException | NumberFormatException e) {
                throw new IllegalArgumentException("Invalid log directory or file budget", e);
            }
        }
        if (bytes == 0 && files == null) return null;
        var logs = new RecentLogs(bytes, files);
        var root = (Logger) LoggerFactory.getLogger(Logger.ROOT_LOGGER_NAME);
        logs.setContext(root.getLoggerContext());
        logs.start();
        root.addAppender(logs);
        return logs;
    }

    @Override
    protected void append(ILoggingEvent event) {
        Level level = event.getLevel();
        String logger = event.getLoggerName();
        String domain = CONTROL.matcher(LogText.domain(logger)).replaceAll("_").replace(' ', '_');
        String message = event.getFormattedMessage();
        if (event.getThrowableProxy() != null) message += " " + ThrowableProxyUtil.asString(event.getThrowableProxy());
        String text = level + " " + logger + " - " + message;
        byte[] encoded = encode(LogText.redact(text.substring(0, Math.min(text.length(), 16384))), 8192);
        boolean lifecycle = level == Level.INFO
                && message != null
                && ((logger.equals(LegioServer.class.getName())
                                && (message.startsWith("Legio server ") || message.startsWith("Stopping:")))
                        || (logger.equals("io.fginc.legio.internal.cluster.SwimMembership")
                                && (message.startsWith("Members (") || message.endsWith(" left"))));
        synchronized (this) {
            long time = event.getTimeStamp();
            if (repeats > 0 && time - lastWarning.time >= 600_000) flushRepeats();
            if (level == Level.WARN) {
                if (lastWarning != null
                        && time >= lastWarning.time
                        && time - lastWarning.time < 600_000
                        && java.util.Arrays.equals(lastWarning.text, encoded)) {
                    repeats++;
                    lastTime = time;
                    return;
                }
                flushRepeats();
                lastWarning = new Line(0, time, level, domain, encoded);
            }
            record(time, level, domain, encoded, lifecycle);
        }
    }

    private static byte[] encode(String text, int limit) {
        byte[] encoded = CONTROL.matcher(text).replaceAll(" ").getBytes(StandardCharsets.UTF_8);
        return truncate(encoded, limit);
    }

    private static byte[] truncate(byte[] encoded, int limit) {
        if (encoded.length <= limit) return encoded;
        int end = limit - 1;
        while ((encoded[end] & 0xc0) == 0x80) end--;
        byte[] result = java.util.Arrays.copyOf(encoded, end + 1);
        result[end] = '~';
        return result;
    }

    private void record(long time, Level level, String domain, byte[] encoded, boolean lifecycle) {
        boolean alert = level.isGreaterOrEqual(Level.WARN);
        Buffer buffer = alert ? warnings : recent;
        if (buffer.budget > 0) buffer.add(new Line(++sequence, time, level, domain, truncate(encoded, buffer.budget)));
        if (files != null) files.write(time, domain, encoded, alert || lifecycle);
    }

    private void flushRepeats() {
        if (repeats == 0) return;
        String original = new String(lastWarning.text, StandardCharsets.UTF_8);
        String summary = "WARN [repeated " + repeats + " times in " + (lastTime - lastWarning.time) / 1000 + "s] "
                + original.substring(5);
        record(lastTime, Level.WARN, lastWarning.domain, encode(summary, 8192), true);
        repeats = 0;
        lastWarning = null;
    }

    @Override
    public void stop() {
        super.stop();
        synchronized (this) {
            flushRepeats();
        }
        if (files != null) files.close();
    }

    String snapshot(long after, Level minimum, String domain) {
        var lines = new ArrayList<Line>();
        StringBuilder result = new StringBuilder();
        synchronized (this) {
            flushRepeats();
            result.append(sequence)
                    .append(' ')
                    .append(recent.since())
                    .append(' ')
                    .append(warnings.since())
                    .append('\n');
            recent.collect(lines, after, minimum, domain);
            warnings.collect(lines, after, minimum, domain);
        }
        lines.sort(Comparator.comparingLong(Line::id));
        for (Line line : lines.subList(Math.max(0, lines.size() - 100), lines.size())) {
            result.append(line.time)
                    .append(' ')
                    .append(new String(line.text, StandardCharsets.UTF_8))
                    .append('\n');
        }
        result.setLength(result.length() - 1); // Http.send appends the final newline.
        return result.toString();
    }

    void read(HttpExchange ex, String member) throws IOException {
        if (!Http.readOnly(ex)) return;
        ex.getResponseHeaders().set("Cache-Control", "no-store");
        try {
            String level = Http.queryParameter(ex, "level");
            Level minimum = level == null ? Level.TRACE : Level.toLevel(level, null);
            if (minimum == null || !minimum.isGreaterOrEqual(Level.TRACE) || minimum == Level.OFF)
                throw new IllegalArgumentException();
            String cursor = Http.queryParameter(ex, "after");
            long after = cursor == null ? 0 : Long.parseLong(cursor);
            if (after < 0) throw new IllegalArgumentException();
            String domain = Http.queryParameter(ex, "domain");
            String before = Http.queryParameter(ex, "before");
            if (files != null) ex.getResponseHeaders().set("X-Legio-Log-File-Drops", Long.toString(files.lost()));
            if (before != null) {
                long time = Long.parseLong(before);
                if (time <= 0 || after != 0) throw new IllegalArgumentException();
                if (files == null) Http.sendError(ex, 404, "Log history disabled");
                else Http.send(ex, 200, member + " " + files.history(time, minimum, domain));
            } else if (recent.budget == 0) {
                Http.sendError(ex, 404, "Log buffer disabled");
            } else Http.send(ex, 200, member + " " + snapshot(after, minimum, domain));
        } catch (IllegalArgumentException e) {
            Http.sendError(ex, 400, "Invalid log filter");
        }
    }
}

package io.fginc.legio.otlp;

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.classic.spi.IThrowableProxy;
import ch.qos.logback.classic.spi.ThrowableProxyUtil;
import ch.qos.logback.core.UnsynchronizedAppenderBase;
import io.fginc.legio.reports.spi.LogText;
import io.opentelemetry.api.common.AttributeKey;
import io.opentelemetry.api.logs.LogRecordBuilder;
import io.opentelemetry.api.logs.LoggerProvider;
import io.opentelemetry.api.logs.Severity;
import io.opentelemetry.context.Context;
import java.util.ArrayDeque;
import java.util.Queue;
import java.util.regex.Pattern;

/** Hands each log line to OpenTelemetry. Never blocks the thread that logs. */
final class OtlpAppender extends UnsynchronizedAppenderBase<ILoggingEvent> {
    static final AttributeKey<String> DOMAIN = AttributeKey.stringKey("legio.domain");
    private static final AttributeKey<String> THREAD = AttributeKey.stringKey("thread.name");
    private static final AttributeKey<String> ERROR_TYPE = AttributeKey.stringKey("exception.type");
    private static final AttributeKey<String> ERROR_MESSAGE = AttributeKey.stringKey("exception.message");
    private static final AttributeKey<String> ERROR_STACK = AttributeKey.stringKey("exception.stacktrace");

    /** The colors of the start banner. */
    private static final Pattern ANSI = Pattern.compile("\u001b\\[[0-9;]*m");

    private final Delivery delivery;
    /** Lines logged before {@link #sendTo}; guarded by this. */
    private final Queue<Pending> early = new ArrayDeque<>();

    private record Pending(ILoggingEvent event, Context context) {}

    private volatile LoggerProvider provider;

    OtlpAppender(Delivery delivery) {
        this.delivery = delivery;
    }

    @Override
    protected void append(ILoggingEvent event) {
        String logger = event.getLoggerName();
        // What sending a line logs must not become a line to send.
        if (logger.startsWith("io.opentelemetry.") || logger.startsWith("jdk.internal.httpclient")) return;
        if (!delivery.admit()) return;
        LoggerProvider target = provider;
        if (target == null) {
            synchronized (this) {
                target = provider;
                if (target == null) {
                    // Both are computed once, by the thread that logs.
                    event.getFormattedMessage();
                    event.getThreadName();
                    early.add(new Pending(event, Context.current()));
                    return;
                }
            }
        }
        try {
            emit(target, event, Context.current());
        } catch (RuntimeException e) {
            delivery.abandon();
            throw e; // Logback keeps it in its status
        }
    }

    /** Sends the lines kept so far, in their order, then each new one. */
    synchronized void sendTo(LoggerProvider target) {
        for (Pending line; (line = early.poll()) != null; ) emit(target, line.event, line.context);
        provider = target;
    }

    private static void emit(LoggerProvider target, ILoggingEvent event, Context context) {
        String message = LogText.redact(event.getFormattedMessage());
        LogRecordBuilder line = target.get(event.getLoggerName())
                .logRecordBuilder()
                .setContext(context)
                .setTimestamp(event.getInstant())
                .setSeverity(severity(event.getLevel()))
                .setSeverityText(event.getLevel().toString())
                .setBody(ANSI.matcher(message).replaceAll(""))
                .setAttribute(THREAD, event.getThreadName());
        line.setAttribute(DOMAIN, LogText.domain(event.getLoggerName()));
        IThrowableProxy error = event.getThrowableProxy();
        if (error != null) {
            line.setAttribute(ERROR_TYPE, error.getClassName());
            if (error.getMessage() != null) line.setAttribute(ERROR_MESSAGE, LogText.redact(error.getMessage()));
            line.setAttribute(ERROR_STACK, LogText.redact(ThrowableProxyUtil.asString(error)));
        }
        line.emit();
    }

    private static Severity severity(Level level) {
        return switch (level.toInt()) {
            case Level.ERROR_INT -> Severity.ERROR;
            case Level.WARN_INT -> Severity.WARN;
            case Level.INFO_INT -> Severity.INFO;
            case Level.DEBUG_INT -> Severity.DEBUG;
            default -> Severity.TRACE;
        };
    }
}

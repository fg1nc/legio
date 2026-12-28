package io.fginc.legio.otlp;

import io.opentelemetry.exporter.internal.FailedExportException.HttpExportException;
import io.opentelemetry.sdk.common.CompletableResultCode;
import io.opentelemetry.sdk.logs.data.LogRecordData;
import io.opentelemetry.sdk.logs.export.LogRecordExporter;
import java.util.Collection;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Counts the lines on their way. The SDK drops lines silently when its queue is full; admitting no
 * more than the queue holds makes every loss visible here. Says once that the destination fails,
 * and once that it answers again.
 */
final class Delivery {
    private static final Logger LOG = LoggerFactory.getLogger(Delivery.class);

    private final int capacity;
    private final AtomicLong waiting = new AtomicLong();
    private final AtomicLong lost = new AtomicLong();
    private final AtomicBoolean failing = new AtomicBoolean();

    Delivery(int capacity) {
        this.capacity = capacity;
    }

    /** Whether one more line may wait; otherwise it is lost. Never blocks. */
    boolean admit() {
        if (waiting.incrementAndGet() <= capacity) return true;
        waiting.decrementAndGet();
        lost.incrementAndGet();
        return false;
    }

    /** An admitted line that never left. */
    void abandon() {
        waiting.decrementAndGet();
        lost.incrementAndGet();
    }

    /** Lines lost, and those still waiting. */
    long undelivered() {
        return lost.get() + waiting.get();
    }

    LogRecordExporter watch(LogRecordExporter exporter) {
        return new LogRecordExporter() {
            @Override
            public CompletableResultCode export(Collection<LogRecordData> logs) {
                int lines = logs.size();
                CompletableResultCode result = exporter.export(logs);
                return result.whenComplete(() -> done(lines, result));
            }

            @Override
            public CompletableResultCode flush() {
                return exporter.flush();
            }

            @Override
            public CompletableResultCode shutdown() {
                return exporter.shutdown();
            }
        };
    }

    private void done(int lines, CompletableResultCode result) {
        waiting.addAndGet(-lines);
        if (result.isSuccess()) {
            if (failing.compareAndSet(true, false)) {
                LOG.info("Logs are sent by OTLP again; {} lines were lost", lost.get());
            }
            return;
        }
        lost.addAndGet(lines);
        if (failing.compareAndSet(false, true)) {
            LOG.warn(
                    "Cannot send logs by OTLP, lines are lost until the destination answers: {}",
                    reason(result.getFailureThrowable()));
        }
    }

    /** The status of the answer, such as 401 for a wrong token, or why there is none. */
    static String reason(Throwable failure) {
        if (failure instanceof HttpExportException http && http.failedWithResponse()) {
            return "HTTP " + http.getResponse().getStatusCode();
        }
        if (failure == null) return "refused";
        Throwable cause = failure.getCause() == null ? failure : failure.getCause();
        String type = cause.getClass().getSimpleName();
        return cause.getMessage() == null ? type : type + ": " + cause.getMessage();
    }
}

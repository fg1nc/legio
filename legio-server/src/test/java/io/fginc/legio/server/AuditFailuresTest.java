package io.fginc.legio.server;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;
import io.fginc.legio.server.spi.AdminAction;
import io.fginc.legio.server.spi.AuditSink;
import java.time.Instant;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;
import org.slf4j.LoggerFactory;

class AuditFailuresTest {
    @Test
    void oneTracePerIncidentAndPeriodicTotalsAcrossBothSinks() {
        var logger = (Logger) LoggerFactory.getLogger(Extensions.class);
        var events = new ListAppender<ILoggingEvent>();
        events.start();
        logger.addAppender(events);
        try {
            var failures = new Extensions.AuditFailures("sample");
            var action = new AdminAction(Instant.EPOCH, "member", 1, "", "operator", "state.active", "accepted", 200);
            var error = new IllegalStateException("disk full");
            AuditSink admin = ignored -> {};
            AuditSink operations = ignored -> {};
            long minute = TimeUnit.MINUTES.toNanos(1);
            failures.missed(admin, action, error, 0);
            failures.recorded(operations);
            failures.missed(operations, action, error, 1);
            failures.recorded(admin);
            failures.missed(operations, action, error, minute - 1);
            assertEquals(1, events.list.size());
            assertNotNull(events.list.getFirst().getThrowableProxy());
            failures.missed(operations, action, error, minute);
            assertEquals(2, events.list.size());
            assertNull(events.list.getLast().getThrowableProxy());
            assertTrue(events.list.getLast().getFormattedMessage().contains("4 audit entries"));
            failures.recorded(operations);
            failures.missed(admin, action, error, minute + 1);
            assertNotNull(events.list.getLast().getThrowableProxy());
        } finally {
            logger.detachAppender(events);
            events.stop();
        }
    }
}

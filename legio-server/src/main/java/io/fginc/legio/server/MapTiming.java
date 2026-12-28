package io.fginc.legio.server;

import io.fginc.legio.reports.Observatory;
import java.util.function.Supplier;

/// Time only calls that reached a map. HTTP authorization, decoding and sending the reply
/// are outside this scope. A miss or an absent DELETE is a completed call.
final class MapTiming {
    private MapTiming() {}

    static <T> T measure(Observatory monitor, boolean write, Supplier<T> operation) {
        if (monitor == null) return operation.get();
        long started = System.nanoTime();
        boolean failed = true;
        try {
            T result = operation.get();
            failed = false;
            return result;
        } finally {
            monitor.record(write, System.nanoTime() - started, failed);
        }
    }
}

package io.fginc.legio.server;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpHandler;
import io.fginc.legio.ClusterInfo;
import io.fginc.legio.LegioNode;
import io.fginc.legio.Redundancy;
import java.io.IOException;
import java.net.InetAddress;
import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

/**
 * Bounded readiness and preStop checks. Concurrent callers share one storage survey. The route is
 * open, so a long wait is limited per caller: at most {@value #MAX_WAITING_PER_ADDRESS} waits of
 * more than {@value #SHORT_WAIT_SECONDS} seconds from one address at once, the next ones get 429 at
 * once. Short checks, such as the readiness probe's {@code /health/safe/1}, are never refused: they
 * end on their own, and a flood from other addresses cannot take the place of the kubelet's
 * readiness probe or preStop hook.
 */
final class SafetyProbe implements HttpHandler {
    /** Long waits from one address at once: a pod's preStop hook and an operator need fewer. */
    static final int MAX_WAITING_PER_ADDRESS = 2;

    /** Waits up to this many seconds are never counted nor refused. */
    static final int SHORT_WAIT_SECONDS = 5;

    private final LegioNode legio;
    private final int maxWaiting;
    private final Map<InetAddress, Integer> waiting = new HashMap<>();
    private CompletableFuture<ClusterInfo> survey;

    SafetyProbe(LegioNode legio) {
        this(legio, MAX_WAITING_PER_ADDRESS);
    }

    SafetyProbe(LegioNode legio, int maxWaitingPerAddress) {
        this.legio = legio;
        this.maxWaiting = maxWaitingPerAddress;
    }

    private synchronized CompletableFuture<ClusterInfo> survey() {
        if (survey == null || survey.isDone()) survey = legio.clusterInfo();
        return survey;
    }

    @Override
    public void handle(HttpExchange exchange) throws IOException {
        if (!Http.readOnly(exchange)) return;
        String path = exchange.getRequestURI().getPath();
        if (!path.matches("/health/safe/[1-9][0-9]{0,2}")) {
            Http.send(exchange, 400, "Expected timeout in seconds (1-300)");
            return;
        }
        int seconds = Integer.parseInt(path.substring(path.lastIndexOf('/') + 1));
        if (seconds > 300) {
            Http.send(exchange, 400, "Maximum 300 seconds");
            return;
        }
        InetAddress caller =
                seconds > SHORT_WAIT_SECONDS ? exchange.getRemoteAddress().getAddress() : null;
        if (caller != null && !enter(caller)) {
            Http.send(exchange, 429, "Too many safety checks waiting from this address");
            return;
        }
        boolean safe;
        try {
            safe = waitSafe(seconds);
        } finally {
            if (caller != null) leave(caller);
        }
        Http.send(exchange, safe ? 200 : 503, safe ? "SAFE" : "NOT_SAFE");
    }

    private synchronized boolean enter(InetAddress caller) {
        int count = waiting.getOrDefault(caller, 0);
        if (count >= maxWaiting) return false;
        waiting.put(caller, count + 1);
        return true;
    }

    private synchronized void leave(InetAddress caller) {
        waiting.computeIfPresent(caller, (address, count) -> count == 1 ? null : count - 1);
    }

    private boolean waitSafe(int seconds) {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(seconds);
        boolean safe = false;
        try {
            while (System.nanoTime() < deadline) {
                if (legio.isReady()) {
                    var info = survey().get(deadline - System.nanoTime(), TimeUnit.NANOSECONDS);
                    if (info.complete() && info.redundancy() == Redundancy.SAFE && legio.isReady()) {
                        safe = true;
                        break;
                    }
                }
                TimeUnit.NANOSECONDS.sleep(Math.min(TimeUnit.SECONDS.toNanos(1), deadline - System.nanoTime()));
            }
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
        } catch (ExecutionException | TimeoutException | RuntimeException unavailable) {
            // A missing report cannot authorize the next restart.
        }
        return safe;
    }
}

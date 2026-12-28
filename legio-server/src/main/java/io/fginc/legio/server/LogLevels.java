package io.fginc.legio.server;

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.Logger;
import com.sun.net.httpserver.HttpExchange;
import io.fginc.legio.LegioNode;
import java.io.IOException;
import java.util.HashMap;
import java.util.Locale;
import java.util.Map;
import java.util.StringJoiner;
import java.util.TreeMap;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.ScheduledThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import org.slf4j.LoggerFactory;

/** One lease per domain. Restore inheritance as well as explicit levels from a custom configuration. */
final class LogLevels implements AutoCloseable {
    private static final Map<String, String> DOMAINS = new TreeMap<>(Map.of(
            "partition",
            "io.fginc.legio.internal.partition",
            "cluster",
            "io.fginc.legio.internal.cluster",
            "stream",
            "io.fginc.legio.stream",
            "dataset",
            "io.fginc.legio.dataset",
            "network",
            "io.fginc.legio.internal.net",
            "map",
            "io.fginc.legio.internal.data",
            "compute",
            "io.fginc.legio.compute",
            "raft",
            "io.fginc.legio.raft"));
    private final ScheduledThreadPoolExecutor timer =
            new ScheduledThreadPoolExecutor(1, Thread.ofPlatform().daemon().factory());
    private final Map<String, Level> originals = new HashMap<>();
    private final Map<String, ScheduledFuture<?>> leases = new HashMap<>();

    LogLevels() {
        timer.setRemoveOnCancelPolicy(true);
    }

    static Level initial(Map<String, String> env) {
        return parse(env.getOrDefault("LEGIO_LOG_LEVEL", "INFO"));
    }

    static void configure(Map<String, String> env) {
        ((Logger) LoggerFactory.getLogger(Logger.ROOT_LOGGER_NAME)).setLevel(initial(env));
    }

    private static Level parse(String value) {
        String name = value.strip().toUpperCase(Locale.ROOT);
        if (!name.matches("TRACE|DEBUG|INFO|WARN|ERROR|OFF"))
            throw new IllegalArgumentException(
                    "Expected LEGIO_LOG_LEVEL / --log-level TRACE, DEBUG, INFO, WARN, ERROR or OFF");
        return Level.toLevel(name);
    }

    private static Logger logger(String domain) {
        return (Logger) LoggerFactory.getLogger(DOMAINS.get(domain));
    }

    synchronized void change(String domain, String level, long seconds) {
        if (domain == null || !DOMAINS.containsKey(domain) || seconds < 1 || seconds > 86400 || timer.isShutdown())
            throw new IllegalArgumentException("Expected a known domain and 1..86400 seconds");
        Level target = parse(level);
        Logger log = logger(domain);
        if (!leases.containsKey(domain)) originals.put(domain, log.getLevel());
        var previous = leases.put(domain, timer.schedule(() -> expire(domain), seconds, TimeUnit.SECONDS));
        if (previous != null) previous.cancel(false);
        log.setLevel(target);
    }

    private synchronized void expire(String domain) {
        var current = leases.get(domain);
        if (current != null && current.getDelay(TimeUnit.NANOSECONDS) <= 0) restore(domain);
    }

    private void restore(String domain) {
        leases.remove(domain).cancel(false);
        logger(domain).setLevel(originals.remove(domain));
    }

    synchronized void reset() {
        for (String domain : DOMAINS.keySet()) if (leases.containsKey(domain)) restore(domain);
    }

    private synchronized String status() {
        var result = new StringJoiner(" ");
        for (String domain : DOMAINS.keySet()) {
            var lease = leases.get(domain);
            result.add(domain + "=" + logger(domain).getEffectiveLevel()
                    + (lease == null ? "" : "(" + Math.max(0, lease.getDelay(TimeUnit.SECONDS)) + "s)"));
        }
        return result.toString();
    }

    void handle(LegioNode node, HttpExchange ex) throws IOException {
        ex.getResponseHeaders().set("Cache-Control", "no-store");
        String path = ex.getRequestURI().getRawPath();
        if (ex.getPrincipal() == null) {
            Http.sendError(ex, 403, "Logs require the operator token");
        } else if (path.equals("/cluster/logs/members") && ex.getRequestMethod().equals("GET")) {
            var rows = new StringJoiner("\n");
            for (var info : node.info().members()) {
                String url = info.local() ? "local" : info.attributes().getOrDefault(HttpApi.URL_ATTRIBUTE, "");
                rows.add(info.member().uuid() + "\t" + info.generation() + "\t" + url.replaceAll("\\p{Cntrl}", ""));
            }
            Http.send(ex, 200, rows.toString());
        } else if (!path.equals("/cluster/logs")) {
            Http.sendError(ex, 404, "Not found");
        } else {
            var local = node.info().members().stream()
                    .filter(m -> m.local())
                    .findFirst()
                    .orElseThrow();
            String key = local.member().uuid() + "@" + local.generation();
            if (!key.equals(Http.queryParameter(ex, "member"))) {
                Http.sendError(ex, 409, "Member changed");
                return;
            }
            if (ex.getRequestMethod().equals("POST")) {
                try {
                    String level = Http.queryParameter(ex, "level");
                    String seconds = Http.queryParameter(ex, "seconds");
                    if ("reset".equals(level)) reset();
                    else if (level == null) throw new IllegalArgumentException();
                    else
                        change(
                                Http.queryParameter(ex, "domain"),
                                level,
                                seconds == null ? 600 : Long.parseLong(seconds));
                } catch (IllegalArgumentException e) {
                    Http.sendError(ex, 400, "Invalid log level, domain or duration");
                    return;
                }
            } else if (!ex.getRequestMethod().equals("GET")) {
                Http.sendError(ex, 405, "Expected GET or POST");
                return;
            }
            Http.send(ex, 200, status());
        }
    }

    @Override
    public synchronized void close() {
        reset();
        timer.shutdownNow();
    }
}

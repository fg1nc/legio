package io.fginc.legio.console;

import com.sun.net.httpserver.HttpExchange;
import io.fginc.legio.cli.LegioClient;
import java.io.IOException;
import java.io.OutputStream;
import java.nio.charset.StandardCharsets;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;

/**
 * The page's live view, as Server-Sent Events ({@code GET /api/events}): {@code event: info} with
 * the document of {@code info --json}, {@code event: apps} with that of {@code apps --json}. A page
 * gets both when it connects, then each again when it changes: the cluster is read every
 * {@value #PERIOD_MS} ms while at least one page listens, not at all otherwise. A comment line
 * after {@value #KEEP_ALIVE_MS} ms of silence finds the pages that went away.
 *
 * <p>Each page is written to by its own request's thread, never by the one that reads the cluster:
 * that one only leaves the latest documents to each page, which sends what changed when it can. A
 * page that reads slowly, or not at all, skips the states it missed and holds back no other page. At
 * most {@value #MAX_PAGES} pages listen at once; the next ones get 429.
 */
final class LiveEvents implements AutoCloseable {

    static final long PERIOD_MS = 1000;
    static final long KEEP_ALIVE_MS = 15_000;

    /** Pages that may listen at once. */
    static final int MAX_PAGES = 32;

    private static final System.Logger log = System.getLogger(LiveEvents.class.getName());

    /** What a page was sent last, and the latest state to send it: one slot each, never a backlog. */
    private static final class Page {
        String sentInfo;
        String sentApps;
        String info;
        String apps;
        long lastWrite;
        boolean closed;
    }

    private final LegioClient client;
    private final Set<Page> pages = ConcurrentHashMap.newKeySet();
    private final ScheduledExecutorService timer;

    LiveEvents(LegioClient client) {
        this.client = client;
        this.timer = Executors.newSingleThreadScheduledExecutor(task -> {
            Thread thread = new Thread(task, "legio-console-events");
            thread.setDaemon(true);
            return thread;
        });
        timer.scheduleWithFixedDelay(this::tick, PERIOD_MS, PERIOD_MS, TimeUnit.MILLISECONDS);
    }

    /**
     * Streams to a page on the calling thread: the current state, then its changes, until the page
     * goes away or the console stops. Closes the exchange.
     */
    void stream(HttpExchange ex) throws IOException {
        Page page = new Page();
        try (ex) {
            if (pages.size() >= MAX_PAGES) {
                byte[] body = "Too many pages follow the live view\n".getBytes(StandardCharsets.UTF_8);
                ex.getResponseHeaders().set("Content-Type", "text/plain; charset=utf-8");
                ex.sendResponseHeaders(429, body.length);
                ex.getResponseBody().write(body);
                return;
            }
            try {
                page.info = client.reports().info(io.fginc.legio.operations.OperatorReports.Format.JSON);
                page.apps = io.fginc.legio.operations.ComputeLines.applications(
                        client.services().compute().applications(), true);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new IOException("interrupted", e);
            }
            ex.getResponseHeaders().set("Content-Type", "text/event-stream; charset=utf-8");
            ex.sendResponseHeaders(200, 0);
            pages.add(page);
            while (true) {
                String text = next(page);
                if (text == null || !send(ex, text)) return;
            }
        } catch (InterruptedException stopped) {
            Thread.currentThread().interrupt();
        } finally {
            pages.remove(page);
        }
    }

    /** What to send the page next, once there is something; null when the console stops. */
    private static String next(Page page) throws InterruptedException {
        synchronized (page) {
            while (true) {
                if (page.closed) return null;
                StringBuilder events = new StringBuilder();
                if (!page.info.equals(page.sentInfo)) events.append(event("info", page.info));
                if (!page.apps.equals(page.sentApps)) events.append(event("apps", page.apps));
                long now = System.currentTimeMillis();
                long silence = now - page.lastWrite;
                if (events.isEmpty() && silence >= KEEP_ALIVE_MS) events.append(": keep-alive\n\n");
                if (!events.isEmpty()) {
                    page.sentInfo = page.info;
                    page.sentApps = page.apps;
                    page.lastWrite = now;
                    return events.toString();
                }
                page.wait(KEEP_ALIVE_MS - silence);
            }
        }
    }

    /** How many pages listen. */
    int pages() {
        return pages.size();
    }

    private void tick() {
        if (pages.isEmpty()) return;
        try {
            String info = client.reports().info(io.fginc.legio.operations.OperatorReports.Format.JSON);
            String apps = io.fginc.legio.operations.ComputeLines.applications(
                    client.services().compute().applications(), true);
            for (Page page : pages) {
                synchronized (page) {
                    page.info = info;
                    page.apps = apps;
                    page.notifyAll();
                }
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        } catch (IOException | RuntimeException e) {
            log.log(System.Logger.Level.WARNING, "Web console: cannot read the cluster state: {0}", e.toString());
        }
    }

    /** An event whose data is {@code json}, one {@code data:} line per line of it. */
    static String event(String name, String json) {
        return "event: " + name + "\ndata: " + json.replace("\n", "\ndata: ") + "\n\n";
    }

    /** False when the page is gone. */
    private static boolean send(HttpExchange page, String text) {
        try {
            OutputStream body = page.getResponseBody();
            body.write(text.getBytes(StandardCharsets.UTF_8));
            body.flush();
            return true;
        } catch (IOException gone) {
            return false;
        }
    }

    /** Ends every stream. */
    @Override
    public void close() {
        timer.shutdownNow();
        for (Page page : pages) {
            synchronized (page) {
                page.closed = true;
                page.notifyAll();
            }
        }
    }
}

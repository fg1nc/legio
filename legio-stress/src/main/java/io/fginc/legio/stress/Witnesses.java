package io.fginc.legio.stress;

import io.fginc.legio.chaos.History;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Future;
import java.util.concurrent.Semaphore;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Supplier;

/**
 * Writers whose every acknowledged write is checked at the end, as in {@code legio-chaos}: each
 * writes a unique witness key and its register through one server, then reads the register on
 * another, at the requested consistency. After the load, the witnesses and registers are read again
 * from one server and {@link History#check()} counts lost, unverified, invented and regressed values.
 */
final class Witnesses {
    static final String MAP = "stress-verified";

    /** Final reads in flight at once. All of them together would open one connection each and be refused. */
    static final int FINAL_READS = 32;

    private final Api api;
    private final Supplier<List<Node>> nodes;
    private final String consistency;
    private final long pauseMillis;
    private final AtomicBoolean active = new AtomicBoolean(true);
    private final Semaphore finalReads = new Semaphore(FINAL_READS);
    private final List<Future<History>> writers = new ArrayList<>();

    Witnesses(Api api, Supplier<List<Node>> nodes, String consistency, long pauseMillis) {
        this.api = api;
        this.nodes = nodes;
        this.consistency = consistency;
        this.pauseMillis = pauseMillis;
    }

    void start(ExecutorService pool, int count) {
        for (int i = 0; i < count; i++) {
            int id = i;
            writers.add(pool.submit(() -> write(id)));
        }
    }

    void stop() {
        active.set(false);
    }

    private History write(int id) throws InterruptedException {
        var history = new History();
        String register = "register" + id;
        for (long n = 1; active.get(); n++) {
            var list = nodes.get();
            String own = list.get(id % list.size()).url();
            String value = register + "-" + n;
            // A unique witness per write: a later write cannot hide a lost one.
            history.add(request(own, value, value));
            history.add(request(own, register, value));
            history.add(request(list.get((int) ((id + n) % list.size())).url(), register, null));
            if (pauseMillis > 0) Thread.sleep(pauseMillis);
        }
        return history;
    }

    History.Event request(String base, String key, String value) throws InterruptedException {
        boolean write = value != null;
        var reply = api.send(
                write ? "PUT" : "GET",
                base + "/maps/" + MAP + "/" + key,
                write ? value.getBytes(java.nio.charset.StandardCharsets.UTF_8) : null,
                consistency);
        int status = reply.status();
        boolean success = write ? status == 200 || status == 201 : status == 200 || status == 404;
        // A refusal (no quorum, overload) may come without the header: only a success must confirm it.
        if (success && consistency != null && !consistency.equals(reply.consistency()))
            throw new IllegalStateException("The server did not confirm consistency " + consistency);
        return new History.Event(
                key, write ? value : status == 200 ? reply.body().stripTrailing() : null, write, success);
    }

    /**
     * Final reads of every acknowledged key from one server, {@link #FINAL_READS} at a time, each retried
     * a few times so that one refused request does not count as unverified, then the sum of the reports.
     */
    History.Report verify(ExecutorService pool, String base) throws Exception {
        int acknowledged = 0, reads = 0, errors = 0, lost = 0, unverified = 0, invented = 0, regressions = 0;
        for (int i = 0; i < writers.size(); i++) {
            var history = writers.get(i).get();
            var keys = new HashSet<String>();
            keys.add("register" + i);
            for (var event : history.events()) if (event.write() && event.success()) keys.add(event.key());
            var checks = new ArrayList<Future<History.Event>>();
            for (String key : keys) checks.add(pool.submit(() -> finalRead(base, key)));
            for (var check : checks) history.add(check.get());
            var report = history.check();
            acknowledged += report.acknowledged();
            reads += report.reads();
            errors += report.errors();
            lost += report.lost();
            unverified += report.unverified();
            invented += report.invented();
            regressions += report.regressions();
        }
        return new History.Report(acknowledged, reads, errors, lost, unverified, invented, regressions);
    }

    private History.Event finalRead(String base, String key) throws InterruptedException {
        History.Event event = null;
        for (int attempt = 0; attempt < 5; attempt++) {
            finalReads.acquire();
            try {
                event = request(base, key, null);
            } finally {
                finalReads.release();
            }
            if (event.success()) return event;
            Thread.sleep(1000);
        }
        return event;
    }
}

package io.fginc.legio.stress;

import java.security.SecureRandom;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Base64;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.SplittableRandom;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * One run: start the servers, ramp the load step by step to find where throughput stops growing,
 * hold the plateau at that level while the faults strike one after the other, then stop the load,
 * wait for the cluster to converge and check every acknowledged write.
 */
final class Bench {
    /** What a run does; see the README of the module for the defaults. */
    record Settings(
            int servers,
            int backups,
            Duration duration,
            List<Integer> steps,
            Duration stepLength,
            List<Fault.Kind> faults,
            boolean shuffle,
            Duration faultLength,
            int clockSkewSeconds,
            long seed,
            String consistency,
            long witnessPauseMillis,
            int witnessWriters,
            int keys,
            int valueBytes,
            int fileBytes,
            Map<Workload.Op, Integer> mix,
            Duration sampleEvery,
            Duration recoveryTimeout) {
        Duration plateau() {
            return duration.minus(stepLength.multipliedBy(steps.size()));
        }

        void validate() {
            if (steps.isEmpty() || steps.stream().anyMatch(c -> c < 1 || c > 1024))
                throw new IllegalArgumentException("Steps of 1 to 1024 clients");
            if (plateau().compareTo(Duration.ofMinutes(1)) < 0)
                throw new IllegalArgumentException(
                        "The ramp leaves less than one minute of plateau: lengthen --duration");
            if (clockSkewSeconds < 1) throw new IllegalArgumentException("--clock-skew must be positive");
        }
    }

    private final Machines machines;
    private final Settings settings;
    private final Results results = new Results();
    private Recorder recorder;
    private Api api;

    Bench(Machines machines, Settings settings, Map<String, String> meta) {
        settings.validate();
        this.machines = machines;
        this.settings = settings;
        results.meta.putAll(meta);
    }

    private static String random(int bytes, boolean hex) {
        byte[] b = new byte[bytes];
        new SecureRandom().nextBytes(b);
        return hex
                ? HexFormat.of().formatHex(b)
                : Base64.getUrlEncoder().withoutPadding().encodeToString(b);
    }

    Results run() throws Exception {
        String token = random(24, true);
        log("starting " + machines.machines() + " machines x " + settings.servers() + " servers");
        machines.start(random(32, false), token);
        try (var http = new Api(token, Duration.ofSeconds(10));
                ExecutorService pool = Executors.newVirtualThreadPerTaskExecutor()) {
            api = http;
            if (converge(Duration.ofMinutes(10)) < 0) throw new IllegalStateException("The cluster did not form");
            var workload = new Workload(
                    api, machines::nodes, settings.keys(), settings.valueBytes(), settings.fileBytes(), settings.mix());
            workload.prepare();
            recorder = new Recorder(System.nanoTime());
            var witnesses = new Witnesses(api, machines::nodes, settings.consistency(), settings.witnessPauseMillis());
            int writers = settings.witnessWriters() > 0
                    ? settings.witnessWriters()
                    : machines.nodes().size();
            witnesses.start(pool, writers);
            var running = new AtomicBoolean(true);
            var target = new AtomicInteger();
            var workers = new ArrayList<Future<?>>();
            int most =
                    settings.steps().stream().mapToInt(Integer::intValue).max().orElseThrow();
            for (int i = 0; i < most; i++) {
                int id = i;
                workers.add(pool.submit(() -> {
                    work(workload, id, running, target);
                    return null;
                }));
            }
            var sampler = Thread.ofVirtual().start(() -> sample(running));
            try {
                for (int clients : settings.steps()) {
                    log("step " + clients + " clients");
                    recorder.phase("×" + clients, clients);
                    target.set(clients);
                    Thread.sleep(settings.stepLength().toMillis());
                }
                recorder.end();
                var ramp = recorder.steps();
                int plateauClients = ramp.stream()
                        .max((a, b) -> Double.compare(a.throughput(), b.throughput()))
                        .orElseThrow()
                        .concurrency();
                log("plateau at " + plateauClients + " clients for "
                        + settings.plateau().toSeconds() + " s");
                recorder.phase("plateau", plateauClients);
                target.set(plateauClients);
                long plateauStart = System.nanoTime();
                var schedule = Fault.plan(
                        settings.faults(),
                        settings.shuffle(),
                        settings.seed(),
                        settings.plateau(),
                        settings.faultLength(),
                        machines.machines());
                for (Fault fault : schedule) {
                    long wait = plateauStart + fault.at().toNanos() - System.nanoTime();
                    if (wait > 0) TimeUnit.NANOSECONDS.sleep(wait);
                    results.faults.add(inject(fault));
                }
                long rest = plateauStart + settings.plateau().toNanos() - System.nanoTime();
                if (rest > 0) TimeUnit.NANOSECONDS.sleep(rest);
                recorder.end();
            } finally {
                running.set(false);
                witnesses.stop();
                sampler.join();
                for (var worker : workers) worker.get();
            }
            var steps = recorder.steps();
            for (var step : steps) {
                if (step.name().equals("plateau")) results.plateau = step;
                else results.ramp.add(step);
            }
            int seconds = (int) recorder.now() + 1;
            results.opsPerSecond = recorder.opsPerSecond(seconds);
            results.errorsPerSecond = recorder.errorsPerSecond(seconds);
            log("load stopped, waiting for the cluster to converge");
            if (converge(settings.recoveryTimeout()) < 0) {
                results.verificationNote = "le cluster n'est pas revenu à SAFE en "
                        + settings.recoveryTimeout().toSeconds() + " s";
            }
            log("reading back every acknowledged write");
            results.verification =
                    witnesses.verify(pool, machines.nodes().getFirst().url());
        }
        return results;
    }

    private void work(Workload workload, int id, AtomicBoolean running, AtomicInteger target)
            throws InterruptedException {
        var random = new SplittableRandom(settings.seed() * 7919 + id);
        long n = 0;
        while (running.get()) {
            if (id >= target.get()) {
                Thread.sleep(20);
                continue;
            }
            var op = workload.draw(random);
            long start = System.nanoTime();
            boolean ok;
            try {
                ok = workload.run(op, id, n++, random);
            } catch (RuntimeException e) {
                ok = false;
            }
            recorder.record(op, start, System.nanoTime(), ok);
        }
    }

    private void sample(AtomicBoolean running) {
        long every = settings.sampleEvery().toMillis();
        while (running.get()) {
            try {
                var samples = machines.sample(recorder.now());
                synchronized (results.samples) {
                    results.samples.addAll(samples);
                }
                long until = System.currentTimeMillis() + every;
                while (running.get() && System.currentTimeMillis() < until) Thread.sleep(200);
            } catch (InterruptedException e) {
                return;
            } catch (Exception e) {
                log("sample failed: " + e.getMessage());
            }
        }
    }

    private Fault.Outcome inject(Fault fault) throws InterruptedException {
        var kind = fault.kind();
        if (!machines.supported().contains(kind))
            return new Fault.Outcome(fault, "ignorée", -1, -1, -1, 0, "non disponible sur ces machines");
        long start = recorder.now();
        log("fault " + kind.id + " on " + fault.victims());
        long length = fault.length().toMillis();
        int m = fault.machine();
        try {
            switch (kind) {
                case VM_CRASH -> {
                    machines.crash(m);
                    try {
                        Thread.sleep(length);
                    } finally {
                        machines.boot(m);
                    }
                }
                case PARTITION -> {
                    machines.cut(m, fault.other());
                    try {
                        Thread.sleep(length);
                    } finally {
                        machines.heal(m, fault.other());
                    }
                }
                case DISK_FULL -> {
                    if (settings.backups() < 1
                            || !safe(machines.nodes().getFirst().url(), 300))
                        throw new IllegalStateException("disk-full needs a SAFE cluster with backups");
                    machines.fillDisk(m);
                    try {
                        Thread.sleep(length);
                    } finally {
                        machines.freeDisk(m);
                    }
                    DiskRecovery.repair(
                            machines.nodes(),
                            m,
                            settings.recoveryTimeout(),
                            node -> api.get(node.url() + "/metrics"),
                            machines::restart);
                }
                case CLOCK_SKEW -> {
                    machines.shiftClock(m, settings.clockSkewSeconds());
                    try {
                        Thread.sleep(length);
                    } finally {
                        machines.shiftClock(m, -settings.clockSkewSeconds());
                    }
                }
                case ROLLING_RESTART -> {
                    for (Node node : machines.nodes()) restart(node);
                }
            }
        } catch (InterruptedException e) {
            throw e;
        } catch (Exception e) {
            long now = recorder.now();
            return new Fault.Outcome(
                    fault, "échec", start, now, -1, recorder.errorsBetween(start, now), e.getMessage());
        }
        long repaired = recorder.now();
        double safe = converge(settings.recoveryTimeout());
        long end = recorder.now();
        log("fault " + kind.id + " repaired, SAFE after " + Results.number(safe) + " s");
        return new Fault.Outcome(
                fault,
                safe < 0 ? "échec" : "réussie",
                start,
                repaired,
                safe,
                recorder.errorsBetween(start, end),
                safe < 0
                        ? "pas de retour à SAFE en "
                                + settings.recoveryTimeout().toSeconds() + " s"
                        : "");
    }

    /** Restarts a server and waits for it, as a rolling update does. */
    private void restart(Node node) throws Exception {
        // As the Helm chart's preStop: never stop a server while copies are missing.
        if (!safe(node.url(), 300)) throw new IllegalStateException("not SAFE before restarting " + node.name());
        machines.restart(node);
        if (converge(Duration.ofMinutes(5)) < 0) throw new IllegalStateException(node.name() + " did not rejoin");
    }

    /** Asks for SAFE again and again, in waits shorter than the timeout of the client. */
    private boolean safe(String url, int seconds) throws InterruptedException {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(seconds);
        do {
            if (api.get(url + "/health/safe/5").status() == 200) return true;
            Thread.sleep(200);
        } while (System.nanoTime() < deadline);
        return false;
    }

    /**
     * Waits until every server answers with the full member list and one says the cluster is SAFE.
     * Returns the seconds waited, or -1 after {@code timeout}.
     */
    double converge(Duration timeout) throws InterruptedException {
        long start = System.nanoTime();
        long deadline = start + timeout.toNanos();
        while (System.nanoTime() < deadline) {
            var nodes = machines.nodes();
            boolean ready = true;
            for (Node node : nodes) {
                var reply = api.get(node.url() + "/members");
                if (reply.status() != 200 || reply.body().lines().count() != nodes.size()) {
                    ready = false;
                    break;
                }
            }
            if (ready && safe(nodes.getFirst().url(), 5)) return (System.nanoTime() - start) / 1e9;
            Thread.sleep(1000);
        }
        return -1;
    }

    static void log(String message) {
        System.out.println(java.time.LocalTime.now().withNano(0) + " " + message);
    }
}

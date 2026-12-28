package io.fginc.legio.stress;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Random;

/**
 * One fault of the plateau: its kind, when it starts (from the start of the plateau), how long it
 * lasts, and its victims. {@link #plan} draws instants and victims from the seed only, so the same
 * options give the same schedule.
 */
record Fault(Kind kind, Duration at, Duration length, int machine, int other) {
    enum Kind {
        VM_CRASH("vm-crash", "Arrêt brutal d'une VM entière, puis redémarrage"),
        PARTITION("partition", "Coupure réseau entre deux VM (iptables)"),
        ROLLING_RESTART("rolling-restart", "Redémarrage serveur par serveur (mise à jour progressive simulée)"),
        DISK_FULL("disk-full", "Disque de données plein sur une VM"),
        CLOCK_SKEW("clock-skew", "Horloge d'une VM décalée");

        final String id;
        final String description;

        Kind(String id, String description) {
            this.id = id;
            this.description = description;
        }

        static Kind of(String id) {
            for (Kind kind : values()) if (kind.id.equals(id)) return kind;
            throw new IllegalArgumentException("Unknown fault " + id + ", expected one of " + ids());
        }

        static String ids() {
            var out = new ArrayList<String>();
            for (Kind kind : values()) out.add(kind.id);
            return String.join(",", out);
        }
    }

    String victims() {
        return kind == Kind.ROLLING_RESTART
                ? "tous"
                : kind == Kind.PARTITION ? "vm" + machine + " ↔ vm" + other : "vm" + machine;
    }

    /**
     * The plateau cut in one slot per fault; each fault starts in the first fifth of its slot, at an
     * instant drawn from the seed, and lasts {@code length} (a rolling restart lasts as long as its
     * restarts). With {@code shuffle}, the order of the kinds is drawn from the seed too.
     */
    static List<Fault> plan(
            List<Kind> kinds, boolean shuffle, long seed, Duration plateau, Duration length, int machines) {
        var random = new Random(seed);
        var order = new ArrayList<>(kinds);
        if (shuffle) Collections.shuffle(order, random);
        var faults = new ArrayList<Fault>();
        if (order.isEmpty()) return faults;
        long slot = plateau.toMillis() / order.size();
        for (int i = 0; i < order.size(); i++) {
            long jitter = slot / 5 == 0 ? 0 : (long) (random.nextDouble() * (slot / 5));
            int machine = 1 + random.nextInt(machines);
            int other = 1 + (machine + random.nextInt(machines - 1)) % machines;
            faults.add(new Fault(order.get(i), Duration.ofMillis(i * slot + jitter), length, machine, other));
        }
        return faults;
    }

    /** What happened to a fault during the run. */
    record Outcome(
            Fault fault,
            String status,
            long startSecond,
            long repairedSecond,
            double safeSeconds,
            long errors,
            String note) {
        boolean failed() {
            return status.equals("échec") || status.equals("non jouée");
        }
    }
}

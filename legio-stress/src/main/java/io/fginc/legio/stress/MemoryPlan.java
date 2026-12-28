package io.fginc.legio.stress;

/**
 * Size of the virtual machines for the memory the host has free, checked before {@code vagrant up}.
 * The host keeps {@code reserveMb} for itself (and what else it runs). When the
 * request does not fit and shrinking is allowed, each machine gets the memory left, in steps of
 * 256 MiB, and as many servers as it can hold (1 GiB for the system and 1 GiB per server), down to
 * {@link #MIN_MACHINE_MB} and two servers per machine; three machines always, the fewest the faults
 * between machines need.
 */
record MemoryPlan(int machines, int cpus, int memoryMb, int servers, boolean shrunk) {
    static final int MIN_MACHINE_MB = 3072;
    static final int MIN_SERVERS = 2;

    MemoryPlan {
        if (machines < 3) throw new IllegalArgumentException("At least three machines");
        if (servers < 1 || servers > 8) throw new IllegalArgumentException("1 to 8 servers per machine");
    }

    long neededMb(long reserveMb) {
        return (long) machines * memoryMb + reserveMb;
    }

    static int serversFor(int memoryMb) {
        return (memoryMb - 1024) / 1024;
    }

    /** The plan that fits in {@code freeMb}, or an {@link IllegalStateException} that says what is missing. */
    MemoryPlan fit(long freeMb, long reserveMb, boolean shrink) {
        if (serversFor(memoryMb) < servers)
            throw new IllegalArgumentException(
                    memoryMb + " MiB per machine cannot hold " + servers + " servers (1 GiB each + 1 GiB)");
        if (neededMb(reserveMb) <= freeMb) return this;
        String need = "needs " + neededMb(reserveMb) + " MiB free (" + machines + " x " + memoryMb + " + reserve "
                + reserveMb + "), the host has " + freeMb;
        if (!shrink) throw new IllegalStateException("Not enough memory: " + need + ". Allow shrinking or free memory");
        long perMachine = (freeMb - reserveMb) / machines / 256 * 256;
        if (perMachine < MIN_MACHINE_MB)
            throw new IllegalStateException("Not enough memory even shrunk to " + MIN_MACHINE_MB + " MiB per machine: "
                    + need + ". Stop other programs or lower the reserve");
        int memory = (int) Math.min(memoryMb, perMachine);
        int fitting = Math.min(servers, serversFor(memory));
        if (fitting < MIN_SERVERS) throw new IllegalStateException("Not enough memory for two servers per machine");
        return new MemoryPlan(machines, cpus, memory, fitting, true);
    }

    /** Lines for {@code $GITHUB_ENV} and the Vagrantfile. */
    String environment() {
        return "LEGIO_STRESS_VMS=" + machines + "\nLEGIO_STRESS_CPUS=" + cpus + "\nLEGIO_STRESS_MEMORY_MB=" + memoryMb
                + "\nLEGIO_STRESS_SERVERS=" + servers + "\nLEGIO_STRESS_SHRUNK=" + shrunk + "\n";
    }
}

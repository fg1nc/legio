package io.fginc.legio.stress;

import java.util.List;
import java.util.Set;

/**
 * The machines the servers run on, and the faults they can suffer. {@link VagrantMachines} drives the
 * virtual machines of the release bench; {@link DockerMachines} groups containers, lighter;
 * {@link LocalMachines} runs processes on this computer, to try
 * the bench without virtual machines (the network, disk and clock faults then are not available).
 */
sealed interface Machines extends AutoCloseable permits VagrantMachines, DockerMachines, LocalMachines {
    /** Configures and starts every server with this cluster secret and HTTP token. */
    void start(String secret, String token) throws Exception;

    /** The servers, with their current addresses (a machine may get another one when it boots). */
    List<Node> nodes();

    int machines();

    /** The faults this kind of machine can inject. */
    Set<Fault.Kind> supported();

    /** Power off a whole machine at once. */
    void crash(int machine) throws Exception;

    /** Boot a crashed machine; its servers start by themselves. */
    void boot(int machine) throws Exception;

    /** Drop all traffic between two machines. */
    void cut(int machine, int other) throws Exception;

    void heal(int machine, int other) throws Exception;

    /** Graceful restart of one server (SIGTERM, then start). */
    void restart(Node node) throws Exception;

    /** Fill the data disk of a machine. */
    void fillDisk(int machine) throws Exception;

    void freeDisk(int machine) throws Exception;

    /** Move the clock of a machine by this many seconds (negative: back). */
    void shiftClock(int machine, int seconds) throws Exception;

    /** CPU and memory of every running server. */
    List<Sample> sample(long second) throws Exception;

    @Override
    void close();
}

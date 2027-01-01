package io.fginc.legio.benchmark;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStreamReader;
import java.io.UncheckedIOException;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.TimeUnit;
import java.util.function.BooleanSupplier;

/**
 * Three data members, each in its own JVM, and this JVM as a member that sends the operations. The logs of
 * the members go to {@code benchmark.logs}, a folder.
 */
public final class Cluster implements AutoCloseable {
    private static volatile Cluster current;

    private final List<Child> children = new ArrayList<>();
    /** Frozen members: they keep their ports until they are killed. */
    private final List<Process> frozen = new ArrayList<>();

    final Grid grid;

    Cluster(Product product) throws IOException {
        this(product, false, 1);
    }

    /**
     * @param data whether this JVM holds data too, for the structures copied to every data member:
     *     Hazelcast refuses a replicated map to the others
     * @param backups copies of each map entry besides the owner's
     */
    Cluster(Product product, boolean data, int backups) throws IOException {
        String name = "benchmark-" + ProcessHandle.current().pid();
        int port = freePorts();
        Path logs = Files.createDirectories(Path.of(System.getProperty("benchmark.logs", "build/benchmark/logs")));
        for (int i = 0; i < Grid.MEMBERS; i++) {
            List<String> command = new ArrayList<>();
            command.add(Path.of(System.getProperty("java.home"), "bin", "java").toString());
            command.addAll(Jvm.options(product, Jvm.MEMBER_PROCESSORS));
            command.addAll(List.of("-cp", System.getProperty("java.class.path"), DataMember.class.getName()));
            command.addAll(List.of(
                    product.name(), name, Integer.toString(port), Integer.toString(i), Integer.toString(backups)));
            children.add(new Child(new ProcessBuilder(command)
                    .redirectError(logs.resolve(name + "-" + product + "-" + i + ".log")
                            .toFile())
                    .start()));
        }
        for (Child child : children) {
            child.expectStarted();
        }
        grid = Grid.start(product, name, port, Grid.MEMBERS, data, backups);
        awaitReady(Grid.MEMBERS + 1);
        current = this;
    }

    /** The cluster this JVM is measuring, or null. */
    static Cluster current() {
        return current;
    }

    void awaitReady(int members) {
        await(60, () -> grid.ready(members) && children.stream().allMatch(c -> c.ask(Integer.toString(members)) == 1));
    }

    static void await(int seconds, BooleanSupplier condition) {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(seconds);
        while (!condition.getAsBoolean()) {
            if (System.nanoTime() > deadline) throw new IllegalStateException("not reached in " + seconds + " s");
            sleep(50);
        }
    }

    static void sleep(long millis) {
        try {
            Thread.sleep(millis);
        } catch (InterruptedException e) {
            throw new IllegalStateException(e);
        }
    }

    /** Processor time used by the data members still alive, in nanoseconds. */
    long cpu() {
        return children.stream().mapToLong(c -> c.ask("cpu")).sum();
    }

    /** Heap used by the data members after a full collection, in bytes. */
    long heap() {
        return children.stream().mapToLong(c -> c.ask("heap")).sum();
    }

    /** How a data member goes away without saying goodbye. */
    public enum Outage {
        /** The process dies: the system closes its connections at once. */
        KILLED,
        /** The process stops answering, its connections stay open: a frozen machine, a cut network. */
        FROZEN
    }

    void lose(int index, Outage outage) {
        Process process = children.remove(index).process;
        if (outage == Outage.KILLED) {
            process.destroyForcibly();
            return;
        }
        try {
            frozen.add(process);
            new ProcessBuilder("kill", "-STOP", Long.toString(process.pid()))
                    .start()
                    .waitFor();
        } catch (IOException | InterruptedException e) {
            throw new IllegalStateException(e);
        }
    }

    @Override
    public void close() {
        current = null;
        grid.close();
        for (Child child : children) {
            child.stop();
        }
        for (Process process : frozen) {
            process.destroyForcibly();
            process.onExit().join();
        }
    }

    /** The first of {@link Grid#MEMBERS} + 1 consecutive free ports. */
    static int freePorts() throws IOException {
        for (int first = 21_000; first < 30_000; first += 10) {
            boolean free = true;
            for (int i = 0; i <= Grid.MEMBERS && free; i++) {
                try (var socket = new ServerSocket(first + i, 1, InetAddress.getLoopbackAddress())) {
                    free = socket.isBound();
                } catch (IOException taken) {
                    free = false;
                }
            }
            if (free) return first;
        }
        throw new IOException("no free ports");
    }

    private static final class Child {
        private final Process process;
        private final BufferedReader answers;

        Child(Process process) {
            this.process = process;
            answers = new BufferedReader(new InputStreamReader(process.getInputStream()));
            Runtime.getRuntime().addShutdownHook(new Thread(process::destroyForcibly));
        }

        void expectStarted() throws IOException {
            String line = answers.readLine();
            if (!"started".equals(line)) throw new IOException("member did not start: " + line);
        }

        synchronized long ask(String question) {
            try {
                process.getOutputStream().write((question + "\n").getBytes());
                process.getOutputStream().flush();
                String answer = answers.readLine();
                if (answer == null) throw new IOException("member stopped");
                return Long.parseLong(answer);
            } catch (IOException e) {
                throw new UncheckedIOException(e);
            }
        }

        void stop() {
            try {
                process.getOutputStream().close();
                if (!process.waitFor(20, TimeUnit.SECONDS)) process.destroyForcibly();
            } catch (IOException | InterruptedException e) {
                process.destroyForcibly();
            }
        }
    }
}

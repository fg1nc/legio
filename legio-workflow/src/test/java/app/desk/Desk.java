package app.desk;

import io.fginc.legio.TaskContext;
import io.fginc.legio.dataset.api.DataSink;
import io.fginc.legio.dataset.api.Row;
import io.fginc.legio.spi.ServiceDirectory.Capability;
import java.util.Iterator;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.function.Supplier;

/// What the tests do to the destinations of this JVM. The frozen code does not contain it.
public final class Desk {
    public static final String PASSWORD = "s3cret-of-the-desk";

    /// Moments of an export, in order.
    public enum Moment {
        PREPARE,
        PREPARED,
        ROW,
        WRITTEN,
        COMMIT,
        COMMITTED
    }

    /// Whether the members that start have no destination.
    public static volatile boolean absent;
    /// Thrown by each operation, if any.
    public static volatile Supplier<Exception> broken;

    public static volatile String database;

    private static volatile Hold hold;

    private Desk() {}

    /// Keeps those who come to this moment, until they go on or stop there.
    public static final class Hold {
        private final Moment moment;
        private final CountDownLatch reached;
        private final CountDownLatch open = new CountDownLatch(1);
        private volatile boolean stopped;

        private Hold(Moment moment, int exports) {
            this.moment = moment;
            reached = new CountDownLatch(exports);
        }

        public boolean reached() {
            return reached.getCount() == 0;
        }

        /// Nobody else is kept, and those who are kept stop there, as in a killed process, or go on.
        public void end(boolean stop) {
            stopped = stop;
            hold = null;
            open.countDown();
        }
    }

    public static Hold hold(Moment moment, int exports) {
        hold = new Hold(moment, exports);
        return hold;
    }

    public static void reset() {
        absent = false;
        broken = null;
        if (hold != null) hold.end(true);
    }

    static Capability service(Capability usual) {
        return absent ? new Capability("elsewhere", 1) : usual;
    }

    private static void at(Moment moment) {
        if (Thread.currentThread().getContextClassLoader() != Desk.class.getClassLoader()) {
            throw new AssertionError("The destination runs with the classes of the workflow");
        }
        var now = hold;
        if (now == null || now.moment != moment) return;
        now.reached.countDown();
        boolean interrupted = false;
        while (true) {
            try {
                now.open.await();
                break;
            } catch (InterruptedException ignored) {
                interrupted = true; // like a driver that waits for its answer
            }
        }
        if (interrupted) Thread.currentThread().interrupt();
        if (now.stopped) throw new AssertionError("Killed");
    }

    private static void usable() throws Exception {
        var failure = broken;
        if (failure != null) throw failure.get();
    }

    record Watched(DataSink<Row> sink) implements DataSink<Row> {
        @Override
        public Set<Capability> requirements() {
            return sink.requirements();
        }

        @Override
        public Set<Capability> localRequirements() {
            return sink.localRequirements();
        }

        @Override
        public boolean repeatable() {
            return sink.repeatable();
        }

        @Override
        public void prepare(String writeId, int partitions) throws Exception {
            at(Moment.PREPARE);
            usable();
            sink.prepare(writeId, partitions);
            at(Moment.PREPARED);
        }

        @Override
        public void write(String writeId, int partition, Iterator<? extends Row> rows, TaskContext task)
                throws Exception {
            usable();
            sink.write(
                    writeId,
                    partition,
                    new Iterator<Row>() {
                        private boolean started;

                        @Override
                        public boolean hasNext() {
                            return rows.hasNext();
                        }

                        @Override
                        public Row next() {
                            Row row = rows.next();
                            if (!started) at(Moment.ROW);
                            started = true;
                            return row;
                        }
                    },
                    task);
            at(Moment.WRITTEN);
        }

        @Override
        public void commit(String writeId, int partitions) throws Exception {
            at(Moment.COMMIT);
            usable();
            sink.commit(writeId, partitions);
            at(Moment.COMMITTED);
        }
    }
}

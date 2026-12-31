package io.fginc.legio.internal.net;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.fginc.legio.internal.store.InMemoryPartitionStore;
import io.fginc.legio.internal.time.HybridClock;
import io.fginc.legio.internal.time.SystemClock;
import io.fginc.legio.internal.time.ThreadScheduler;
import io.fginc.legio.sim.SimDisk;
import io.fginc.legio.spi.Address;
import io.fginc.legio.spi.Expiry;
import io.fginc.legio.spi.MapJournal;
import io.fginc.legio.spi.Message;
import io.fginc.legio.spi.MessageType;
import io.fginc.legio.spi.PersistenceProvider;
import io.fginc.legio.spi.Versioned;
import java.io.DataOutput;
import java.io.IOException;
import java.nio.file.Path;
import java.time.Duration;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicLong;
import java.util.logging.Handler;
import java.util.logging.Level;
import java.util.logging.LogRecord;
import java.util.logging.Logger;
import org.junit.jupiter.api.Test;

class MessengerTest {

    /** A message the receiving node does not know, as from a later generation. */
    record Later(String text) implements Message {
        static final MessageType<Later> TYPE = new MessageType<>(9, Later.class, in -> new Later(in.readUTF()));

        @Override
        public void write(DataOutput out) throws IOException {
            out.writeUTF(text);
        }
    }

    /** A message whose byte array announces far more bytes than it carries. */
    record Lying() implements Message {
        static final MessageType<Lying> TYPE = new MessageType<>(8, Lying.class, in -> {
            Wire.readBytes(in);
            return new Lying();
        });

        @Override
        public void write(DataOutput out) throws IOException {
            out.writeInt(Integer.MAX_VALUE - 64);
            out.writeInt(42);
        }
    }

    @Test
    void aMessageAnnouncingMoreBytesThanItCarriesFailsAloneAndTheConnectionGoesOn() throws Exception {
        ThreadScheduler scheduler = new ThreadScheduler();
        try (TcpTransport a = new TcpTransport("127.0.0.1", 0, false, Duration.ofSeconds(2));
                TcpTransport b = new TcpTransport("127.0.0.1", 0, false, Duration.ofSeconds(2))) {
            Messenger receiver = messenger(a, scheduler);
            Messenger sender = messenger(b, scheduler);
            receiver.register(Lying.TYPE, l -> new Ack());
            sender.register(Lying.TYPE, l -> new Ack());
            receiver.register(Later.TYPE, l -> new Ack());
            sender.register(Later.TYPE, l -> new Ack());
            receiver.start();
            sender.start();
            Address to = new Address("127.0.0.1", a.port());

            Failure failure = assertInstanceOf(Failure.class, scheduler.await(sender.request(to, new Lying())));
            assertTrue(failure.message().contains("Malformed message"), failure.message());
            assertInstanceOf(Ack.class, scheduler.await(sender.request(to, new Later("still there"))));
        } finally {
            scheduler.close();
        }
    }

    /** A message whose sender writes a field its reader does not know. */
    record Longer(String text) implements Message {
        static final MessageType<Longer> TYPE = new MessageType<>(7, Longer.class, in -> new Longer(in.readUTF()));

        @Override
        public void write(DataOutput out) throws IOException {
            out.writeUTF(text);
            out.writeLong(5);
        }
    }

    @Test
    void aMessageWithBytesLeftIsRefusedInsteadOfHalfRead() throws Exception {
        ThreadScheduler scheduler = new ThreadScheduler();
        try (TcpTransport a = new TcpTransport("127.0.0.1", 0, false, Duration.ofSeconds(2));
                TcpTransport b = new TcpTransport("127.0.0.1", 0, false, Duration.ofSeconds(2))) {
            Messenger receiver = messenger(a, scheduler);
            Messenger sender = messenger(b, scheduler);
            var served = new CopyOnWriteArrayList<String>();
            receiver.register(Longer.TYPE, l -> {
                served.add(l.text());
                return new Ack();
            });
            sender.register(Longer.TYPE, l -> new Ack());
            receiver.start();
            sender.start();
            Address to = new Address("127.0.0.1", a.port());

            Failure failure = assertInstanceOf(Failure.class, scheduler.await(sender.request(to, new Longer("x"))));
            assertTrue(failure.message().contains("8 bytes left after Longer"), failure.message());
            assertTrue(served.isEmpty(), "served all the same: " + served);
        } finally {
            scheduler.close();
        }
    }

    @Test
    void aPeerThatDoesNotKnowAMessageTypeIsSaidToRunAnEarlierVersion() throws Exception {
        ThreadScheduler scheduler = new ThreadScheduler();
        try (TcpTransport earlier = new TcpTransport("127.0.0.1", 0, false, Duration.ofSeconds(2));
                TcpTransport later = new TcpTransport("127.0.0.1", 0, false, Duration.ofSeconds(2))) {
            Messenger receiver = messenger(earlier, scheduler);
            Messenger sender = messenger(later, scheduler);
            sender.register(Later.TYPE, l -> new Ack());
            receiver.start();
            sender.start();
            Address to = new Address("127.0.0.1", earlier.port());

            Failure failure = assertInstanceOf(Failure.class, scheduler.await(sender.request(to, new Later("x"))));
            assertEquals(
                    to + " does not know Later (message type 9): it runs an earlier Legio version; upgrade every"
                            + " member to use this feature",
                    failure.message());
            IOException call = assertThrows(IOException.class, () -> sender.call(to, new Later("x")));
            assertTrue(call.getMessage().contains("earlier Legio version"), call.getMessage());
        } finally {
            scheduler.close();
        }
    }

    @Test
    void repeatedJournalRefusalsReplyEveryTimeAndLogAtMostOnceAMinute() throws Exception {
        SimDisk disk = new SimDisk();
        AtomicLong millis = new AtomicLong();
        var records = new CopyOnWriteArrayList<LogRecord>();
        Handler capture = new Handler() {
            @Override
            public void publish(LogRecord record) {
                if (record.getLevel().intValue() >= Level.WARNING.intValue()) {
                    records.add(record);
                }
            }

            @Override
            public void flush() {}

            @Override
            public void close() {}
        };
        Logger journal = Logger.getLogger(MapJournal.class.getName());
        Logger requests = Logger.getLogger(Messenger.class.getName());
        journal.addHandler(capture);
        requests.addHandler(capture);
        ThreadScheduler scheduler = new ThreadScheduler();
        try (var store = PersistenceProvider.load()
                        .openJournal(
                                new InMemoryPartitionStore(1),
                                disk,
                                new MapJournal.Settings(Path.of("/data/maps"), MapJournal.Sync.INTERVAL, 1 << 20),
                                1,
                                map -> true,
                                Runnable::run,
                                millis::get);
                TcpTransport a = new TcpTransport("127.0.0.1", 0, false, Duration.ofSeconds(2));
                TcpTransport b = new TcpTransport("127.0.0.1", 0, false, Duration.ofSeconds(2))) {
            store.recover();
            var value = new Versioned(new byte[] {1}, 1, "w", Expiry.NONE);
            store.put(0, "orders", new byte[] {1}, value);
            disk.failNextForce();
            assertFalse(store.syncDirty());
            Messenger receiver = messenger(a, scheduler);
            Messenger sender = messenger(b, scheduler);
            receiver.register(Later.TYPE, request -> {
                store.put(0, "orders", new byte[] {2}, value);
                return new Ack();
            });
            sender.register(Later.TYPE, request -> new Ack());
            receiver.start();
            sender.start();
            Address to = new Address("127.0.0.1", a.port());
            for (long now : new long[] {0, 1, 59_999, 60_000, 60_001, 119_999, 120_000}) {
                millis.set(now);
                Failure reply =
                        assertInstanceOf(Failure.class, scheduler.await(sender.request(to, new Later("write"))));
                assertTrue(reply.message().contains(store.failure()), reply::message);
                assertEquals(1 + now / 60_000, records.size());
            }
            assertNotNull(records.getFirst().getThrown());
            assertNull(records.get(1).getThrown());
            assertNull(records.get(2).getThrown());
        } finally {
            journal.removeHandler(capture);
            requests.removeHandler(capture);
            scheduler.close();
        }
    }

    private static Messenger messenger(TcpTransport transport, ThreadScheduler scheduler) {
        return new Messenger(
                transport,
                scheduler,
                Duration.ofSeconds(5),
                new HybridClock(SystemClock.INSTANCE, Duration.ofSeconds(5)));
    }
}

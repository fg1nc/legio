package io.fginc.legio.dataset;

import io.fginc.legio.engine.Codec;
import io.fginc.legio.engine.Fields;
import io.fginc.legio.spi.BoundedInput;
import java.io.DataInput;
import java.io.DataOutput;
import java.io.IOException;
import java.util.ArrayList;
import java.util.List;

/**
 * What became of each partition of a {@link TaskSpec} on the member that ran it. A failure of the
 * application's code is not here: it fails the whole compute task.
 */
sealed interface TaskOutcome {

    int partition();

    /**
     * Computed: see {@link TaskDone}, whose member is the one that ran it.
     *
     * @param durationMicros worker time, -1 when unknown
     * @param receivedBytes  bytes of shuffles fetched from other members, -1 when unknown
     */
    record Done(
            int partition,
            long[] sizes,
            ResultStore.Part result,
            byte[] sideData,
            long durationMicros,
            long receivedBytes)
            implements TaskOutcome {
        Done measured(long micros, long received) {
            return new Done(partition, sizes, result, sideData, micros, received);
        }
    }

    /** Not computed: the member is draining or no longer serves the requested partition. */
    record NotServed(int partition) implements TaskOutcome {}

    /**
     * Not computed: a map output of {@code shuffle} on member {@code member} could not be read; the
     * job computes that member's outputs of the shuffle again.
     */
    record FetchFailed(int partition, int shuffle, String member) implements TaskOutcome {}

    static byte[] encode(List<TaskOutcome> outcomes) {
        return Codec.encode(out -> {
            out.writeInt(outcomes.size());
            for (TaskOutcome outcome : outcomes) {
                write(out, outcome);
            }
            // Appended after the complete batch so older coordinators can skip measurements.
            for (TaskOutcome outcome : outcomes) {
                if (outcome instanceof Done d) {
                    out.writeLong(d.durationMicros());
                    out.writeLong(d.receivedBytes());
                }
            }
        });
    }

    static List<TaskOutcome> decode(byte[] bytes) {
        return Codec.decode(bytes, in -> {
            int n = BoundedInput.count(in, 1);
            List<TaskOutcome> outcomes = new ArrayList<>(n);
            for (int i = 0; i < n; i++) {
                outcomes.add(read(in));
            }
            return Fields.appended(
                    in,
                    body -> {
                        for (int i = 0; i < n; i++) {
                            if (outcomes.get(i) instanceof Done d)
                                outcomes.set(i, d.measured(body.readLong(), body.readLong()));
                        }
                        return outcomes;
                    },
                    outcomes);
        });
    }

    private static void write(DataOutput out, TaskOutcome outcome) throws IOException {
        out.writeInt(outcome.partition());
        switch (outcome) {
            case Done done -> {
                out.writeByte(0);
                Codec.writeLongs(out, done.sizes());
                ResultStore.write(out, done.result());
                Fields.writeBytes(out, done.sideData());
            }
            case NotServed notServed -> out.writeByte(1);
            case FetchFailed failed -> {
                out.writeByte(2);
                out.writeInt(failed.shuffle());
                out.writeUTF(failed.member());
            }
        }
    }

    private static TaskOutcome read(DataInput in) throws IOException {
        int partition = in.readInt();
        return switch (in.readByte()) {
            case 0 -> new Done(partition, Codec.readLongs(in), ResultStore.read(in), Fields.readBytes(in), -1, -1);
            case 1 -> new NotServed(partition);
            case 2 -> new FetchFailed(partition, in.readInt(), in.readUTF());
            default -> throw new IOException("Unknown task outcome");
        };
    }
}

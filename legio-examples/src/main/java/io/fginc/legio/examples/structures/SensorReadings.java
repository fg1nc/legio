package io.fginc.legio.examples.structures;

import io.fginc.legio.api.Codec;
import io.fginc.legio.api.LegioRingBuffer;
import io.fginc.legio.api.LegioRingBuffer.Batch;
import io.fginc.legio.api.LegioRingBuffer.Element;
import io.fginc.legio.api.SequenceGoneException;
import io.fginc.legio.examples.DemoOutput;
import io.fginc.legio.examples.Demos;
import io.fginc.legio.examples.Expect;
import java.util.List;

/** The last three readings of a sensor. A reader that is too slow learns what it missed, then goes on. */
public final class SensorReadings {
    private SensorReadings() {}

    public static void main(String[] args) throws Exception {
        Demos.main("ring-buffer");
    }

    public static void run(DemoOutput out) throws Exception {
        Pair.run(out, "one member adds readings, the other reads them", (a, b) -> {
            LegioRingBuffer<Integer> sensor = a.ringBuffer("temperature", 3, Codec.INTEGER);
            LegioRingBuffer<Integer> screen = b.ringBuffer("temperature", 3, Codec.INTEGER);
            for (int degrees : List.of(19, 20)) sensor.add(degrees);
            Batch<Integer> first = screen.read(LegioRingBuffer.OLDEST, 10);
            Pair.show(out, List.of(19, 20), values(first));

            for (int degrees : List.of(21, 23)) sensor.add(degrees);
            Pair.show(out, List.of(21, 23), values(screen.read(first.next(), 10)));

            out.step("a reader that kept its first position is too late: 19 was overwritten");
            long slow = first.elements().getFirst().sequence();
            try {
                screen.read(slow, 10);
                Expect.that(false, "19 should be gone");
            } catch (SequenceGoneException gone) {
                Pair.show(out, List.of(20, 21, 23), values(screen.read(gone.resumeAt(), 10)));
            }

            out.step("a full buffer can refuse instead of overwriting");
            Pair.show(out, LegioRingBuffer.FULL, sensor.add(25, LegioRingBuffer.Overflow.REFUSE));
            Pair.show(out, 3, sensor.bounds().size());
        });
    }

    private static List<Integer> values(Batch<Integer> batch) {
        return batch.elements().stream().map(Element::value).toList();
    }
}

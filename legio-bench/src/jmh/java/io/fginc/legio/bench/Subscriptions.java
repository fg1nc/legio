package io.fginc.legio.bench;

import java.util.concurrent.TimeUnit;
import org.openjdk.jmh.annotations.*;

/** A write on a map that has listeners of other keys. */
@BenchmarkMode(Mode.AverageTime)
@OutputTimeUnit(TimeUnit.MICROSECONDS)
public class Subscriptions {
    @State(Scope.Benchmark)
    public static class Listened extends Operations.Cluster {
        @Param({"0", "100", "1000"})
        public int listeners;

        io.fginc.legio.LegioMap<Integer, byte[]> map;
        final byte[] value = new byte[100];
        int index;

        @Setup
        public void setup() throws Exception {
            start(1);
            map = first.memberMap("data");
            for (int i = 0; i < listeners; i++) map.addEntryListener(-1 - i, event -> {}, true);
        }
    }

    @Benchmark
    public void set(Listened m) {
        m.map.set(m.index++ & 1023, m.value);
    }
}

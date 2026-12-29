package io.fginc.legio.benchmark;

import com.sun.management.OperatingSystemMXBean;
import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStreamReader;
import java.lang.management.ManagementFactory;

/**
 * A data member in its own JVM. It answers the questions the load process writes on its standard
 * input, and stops when that input closes.
 */
final class DataMember {
    private DataMember() {}

    public static void main(String[] args) throws IOException {
        Grid grid = Grid.start(
                Product.valueOf(args[0]),
                args[1],
                Integer.parseInt(args[2]),
                Integer.parseInt(args[3]),
                true,
                Integer.parseInt(args[4]));
        System.out.println("started");
        var os = (OperatingSystemMXBean) ManagementFactory.getOperatingSystemMXBean();
        var in = new BufferedReader(new InputStreamReader(System.in));
        for (String line = in.readLine(); line != null; line = in.readLine()) {
            System.out.println(
                    switch (line) {
                        case "cpu" -> os.getProcessCpuTime();
                        case "heap" -> usedHeap();
                        default -> grid.ready(Integer.parseInt(line)) ? 1 : 0;
                    });
        }
        grid.close();
        System.exit(0);
    }

    /** Bytes still used after full collections. */
    private static long usedHeap() {
        for (int i = 0; i < 3; i++) {
            System.gc();
        }
        return ManagementFactory.getMemoryMXBean().getHeapMemoryUsage().getUsed();
    }
}

package io.fginc.legio.benchmark;

import java.util.ArrayList;
import java.util.List;

/** The JVM settings of the processes: the same for both products, plus what Hazelcast documents for itself. */
final class Jvm {
    private Jvm() {}

    /** A member that holds data. */
    static final int MEMBER_PROCESSORS = 3;

    /** The process that sends the operations. */
    static final int LOAD_PROCESSORS = 4;

    static List<String> options(Product product, int processors) {
        List<String> options = new ArrayList<>(List.of(
                "-Xms2g", "-Xmx2g", "-XX:+UseG1GC", "-XX:+AlwaysPreTouch", "-XX:ActiveProcessorCount=" + processors));
        if (product == Product.HAZELCAST) {
            options.addAll(List.of(
                    "--add-modules=java.se",
                    "--add-exports=java.base/jdk.internal.ref=ALL-UNNAMED",
                    "--add-opens=java.base/java.lang=ALL-UNNAMED",
                    "--add-opens=java.base/sun.nio.ch=ALL-UNNAMED",
                    "--add-opens=java.management/sun.management=ALL-UNNAMED",
                    "--add-opens=jdk.management/com.sun.management.internal=ALL-UNNAMED"));
        }
        return options;
    }
}

package io.fginc.legio.benchmark;

/** What the benchmarks compare: Legio with one of the others. */
public enum Product {
    LEGIO("Legio"),
    /** Community Edition. */
    HAZELCAST("Hazelcast"),
    /** A cache inside one JVM. */
    CAFFEINE("Caffeine");

    private final String label;

    Product(String label) {
        this.label = label;
    }

    String label() {
        return label;
    }
}

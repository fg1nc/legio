package io.fginc.legio.examples;

/**
 * What a demo is about. The list of {@code ./gradlew demo}, the gallery and the catalogue of
 * {@code docs/examples} all show the demos under these themes, in this order.
 */
public enum DemoTheme {
    MAPS("Maps and caches", "Maps et caches"),
    STRUCTURES("Data structures", "Structures de données"),
    CONSENSUS("Strong consistency (CP)", "Cohérence forte (CP)"),
    FAILURES("Failures and recovery", "Pannes et reprise"),
    OPERATIONS("Cluster operations", "Exploitation du cluster"),
    SECURITY("Security", "Sécurité"),
    FILES("Shared files", "Fichiers partagés"),
    COMPUTE("Distributed computing", "Calcul distribué"),
    JOBS("Detached and scheduled jobs", "Calculs détachés et planifiés"),
    WORKFLOWS("Batches and workflows", "Lots et workflows"),
    DATASETS("Datasets and SQL", "Datasets et SQL"),
    STREAMS("Streams", "Flux continus"),
    CLIENTS("Clients and applications", "Clients et applications");

    private final String title;
    private final String frenchTitle;

    DemoTheme(String title, String frenchTitle) {
        this.title = title;
        this.frenchTitle = frenchTitle;
    }

    /** The title in the terminal list and in {@code docs/examples/demos.md}. */
    public String title() {
        return title;
    }

    /** The title in the gallery and in {@code docs/examples/demos.fr.md}. */
    public String frenchTitle() {
        return frenchTitle;
    }
}

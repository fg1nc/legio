plugins {
    // Finds the JDKs to download: for gradle/gradle-daemon-jvm.properties, and for the client tests on Java 17 and 21.
    id("org.gradle.toolchains.foojay-resolver-convention") version "1.0.0"
}

rootProject.name = "legio"

include("legio-api", "legio-core", "legio-server", "legio-console", "legio-examples", "legio-python", "legio-nuntius", "legio-cli")
include("legio-render", "legio-operations-api")
include("legio-bench")
include("legio-benchmark")
include("legio-chaos")
// Release load bench on virtual machines (legio-stress/README.md), never published.
include("legio-stress")

include("legio-metrics", "legio-otel", "legio-otlp", "legio-reports")
// Off-heap storage, on the Foreign Function & Memory API.
include("legio-offheap")
include("legio-nearcache")
include("legio-crypto")
include("legio-persistence")
include("legio-trust")
include("legio-pem")

include("legio-ids")
include("legio-cp")
include("legio-raft")
include("legio-query")
// Local views of a map kept up to date, on a member or a client.
include("legio-query-cache")
include("legio-batch")
include("legio-workflow")
// Workflows described in YAML files, with ready-made steps.
include("legio-workflow-yaml")
include("legio-backup", "legio-collections", "legio-compute", "legio-coordination", "legio-dataset", "legio-files")
include("legio-dataset-files", "legio-dataset-csv", "legio-dataset-jdbc", "legio-dataset-parquet")

// SQL queries on datasets, planned by Apache Calcite.
include("legio-sql")
include("legio-jdbc", "legio-jdbc-server")

include("legio-stream", "legio-stream-kafka")

// JCache (JSR-107) provider on Legio maps.
include("legio-jcache")

include("legio-spring-boot-starter")
include("legio-nuntius-spring-boot-starter", "legio-nuntius-quarkus")

// Helpers of the tests of the other modules, never published.
include("legio-testing")

// External provider used only by the member service contract tests.
include("legio-service-test")
include("legio-dataset-client", "legio-stream-client")

// Daily CI transfers only Gradle task outputs. Dependencies, wrappers and credentials stay local.
providers.environmentVariable("LEGIO_CI_BUILD_CACHE").orNull?.let { path ->
    buildCache {
        local {
            directory = file(path)
        }
    }
}

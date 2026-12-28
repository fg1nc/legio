package io.fginc.legio.dataset.parquet;

import static com.tngtech.archunit.lang.syntax.ArchRuleDefinition.fields;
import static com.tngtech.archunit.lang.syntax.ArchRuleDefinition.noClasses;
import static com.tngtech.archunit.library.GeneralCodingRules.ACCESS_STANDARD_STREAMS;

import com.tngtech.archunit.core.importer.ImportOption;
import com.tngtech.archunit.junit.AnalyzeClasses;
import com.tngtech.archunit.junit.ArchTest;
import com.tngtech.archunit.lang.ArchRule;

/**
 * A dataset source and sink module uses Legio like any application: through {@code io.fginc.legio} and
 * {@code io.fginc.legio.spi}, never {@code io.fginc.legio.internal}; it logs through slf4j.
 */
@AnalyzeClasses(
        packages = "io.fginc.legio.dataset.parquet",
        importOptions = {ImportOption.DoNotIncludeTests.class, ImportOption.DoNotIncludeJars.class})
class DatasetParquetArchitectureTest {

    @ArchTest
    static final ArchRule PUBLIC_API_ONLY = noClasses()
            .should()
            .dependOnClassesThat()
            .resideInAPackage("io.fginc.legio.internal..")
            .because("io.fginc.legio.internal can change at any release (ARCHITECTURE.md §2)");

    @ArchTest
    static final ArchRule NO_MUTABLE_STATIC_STATE = fields().that()
            .areStatic()
            .should()
            .beFinal()
            .because("no singleton, no mutable static state (ARCHITECTURE.md §2)");

    @ArchTest
    static final ArchRule NO_STANDARD_STREAMS =
            noClasses().should(ACCESS_STANDARD_STREAMS).because("the module logs through slf4j");
}

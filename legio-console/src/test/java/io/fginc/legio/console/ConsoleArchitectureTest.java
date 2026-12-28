package io.fginc.legio.console;

import static com.tngtech.archunit.lang.syntax.ArchRuleDefinition.fields;
import static com.tngtech.archunit.lang.syntax.ArchRuleDefinition.noClasses;

import com.tngtech.archunit.core.importer.ImportOption;
import com.tngtech.archunit.junit.AnalyzeClasses;
import com.tngtech.archunit.junit.ArchTest;
import com.tngtech.archunit.lang.ArchRule;

/**
 * An application module uses Legio like any application: through {@code io.fginc.legio} and
 * {@code io.fginc.legio.spi}, never {@code io.fginc.legio.internal}. The rules cover the classes of this module,
 * the core's own packages excluded. The console's output is its result, but only its entry point
 * picks the process's streams: everything else writes through {@link ConsoleOutput}.
 */
@AnalyzeClasses(
        packages = "io.fginc.legio",
        importOptions = {ImportOption.DoNotIncludeTests.class, ImportOption.DoNotIncludeJars.class})
class ConsoleArchitectureTest {

    private static final String[] CORE = {"io.fginc.legio", "io.fginc.legio.spi..", "io.fginc.legio.internal.."};

    @ArchTest
    static final ArchRule PUBLIC_API_ONLY = noClasses()
            .that()
            .resideOutsideOfPackages(CORE)
            .should()
            .dependOnClassesThat()
            .resideInAPackage("io.fginc.legio.internal..")
            .because("io.fginc.legio.internal can change at any release; the module exports only io.fginc.legio and"
                    + " io.fginc.legio.spi (ARCHITECTURE.md §2)");

    @ArchTest
    static final ArchRule STREAMS_ONLY_IN_MAIN = noClasses()
            .that()
            .resideInAPackage("io.fginc.legio.console..")
            .and()
            .doNotHaveSimpleName("LegioConsole")
            .should()
            .accessField(System.class, "out")
            .orShould()
            .accessField(System.class, "err")
            .orShould()
            .accessField(System.class, "in")
            .because("results go through ConsoleOutput, to the line editor or the stream main() chose,"
                    + " so that they never break the prompt");

    @ArchTest
    static final ArchRule NO_MUTABLE_STATIC_STATE = fields().that()
            .areDeclaredInClassesThat()
            .resideOutsideOfPackages(CORE)
            .and()
            .areStatic()
            .should()
            .beFinal()
            .because("no singleton, no mutable static state (ARCHITECTURE.md §2)");
}

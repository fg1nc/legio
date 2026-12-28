package io.fginc.legio.examples;

import static com.tngtech.archunit.lang.syntax.ArchRuleDefinition.fields;
import static com.tngtech.archunit.lang.syntax.ArchRuleDefinition.noClasses;

import com.tngtech.archunit.core.importer.ImportOption;
import com.tngtech.archunit.junit.AnalyzeClasses;
import com.tngtech.archunit.junit.ArchTest;
import com.tngtech.archunit.lang.ArchRule;

/**
 * The demos show how an application uses Legio, so they use what an application can: {@code io.fginc.legio}
 * and {@code io.fginc.legio.spi}, never {@code io.fginc.legio.internal}. Nothing writes to the process's streams
 * itself: what a demo shows goes through slf4j ({@link DemoOutput}), like every log.
 */
@AnalyzeClasses(
        packages = "io.fginc.legio",
        importOptions = {ImportOption.DoNotIncludeTests.class, ImportOption.DoNotIncludeJars.class})
class ExamplesArchitectureTest {

    private static final String[] CORE = {"io.fginc.legio", "io.fginc.legio.spi..", "io.fginc.legio.internal.."};

    @ArchTest
    static final ArchRule PUBLIC_API_ONLY = noClasses()
            .that()
            .resideInAPackage("io.fginc.legio.examples..")
            .should()
            .dependOnClassesThat()
            .resideInAPackage("io.fginc.legio.internal..")
            .because(
                    "a demo shows the API an application has: io.fginc.legio and io.fginc.legio.spi (ARCHITECTURE.md §2)");

    @ArchTest
    static final ArchRule OUTPUT_THROUGH_THE_LOGGER = noClasses()
            .that()
            .resideInAPackage("io.fginc.legio.examples..")
            .should()
            .accessField(System.class, "out")
            .orShould()
            .accessField(System.class, "err")
            .orShould()
            .callMethod(Throwable.class, "printStackTrace")
            .because("everything the demos print, results and the demo list included, goes through"
                    + " slf4j (DemoOutput), rendered by Logback");

    @ArchTest
    static final ArchRule STANDARD_INPUT_ONLY_IN_THE_CHILD_NODE = noClasses()
            .that()
            .resideInAPackage("io.fginc.legio.examples..")
            .and()
            .doNotHaveSimpleName("ChildNode")
            .should()
            .accessField(System.class, "in")
            .because("only a child node reads its standard input, to leave when the demo ends");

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

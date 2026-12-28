package io.fginc.legio.sql;

import static com.tngtech.archunit.lang.syntax.ArchRuleDefinition.fields;
import static com.tngtech.archunit.lang.syntax.ArchRuleDefinition.noClasses;
import static com.tngtech.archunit.library.GeneralCodingRules.ACCESS_STANDARD_STREAMS;

import com.tngtech.archunit.core.importer.ImportOption;
import com.tngtech.archunit.junit.AnalyzeClasses;
import com.tngtech.archunit.junit.ArchTest;
import com.tngtech.archunit.lang.ArchRule;

/** Calcite stays in the package that plans; the module uses Legio like any application. */
@AnalyzeClasses(
        packages = "io.fginc.legio.sql",
        importOptions = {ImportOption.DoNotIncludeTests.class, ImportOption.DoNotIncludeJars.class})
class SqlArchitectureTest {

    private static final String PLAN = "io.fginc.legio.sql.internal.plan..";
    private static final String EXEC = "io.fginc.legio.sql.internal.exec..";

    @ArchTest
    static final ArchRule CALCITE_ONLY_PLANS = noClasses()
            .that()
            .resideOutsideOfPackage(PLAN)
            .should()
            .dependOnClassesThat()
            .resideInAnyPackage("org.apache.calcite..", "com.google.common..")
            .because("neither the API nor the code sent to the members shows Calcite");

    @ArchTest
    static final ArchRule TASKS_DO_NOT_PLAN = noClasses()
            .that()
            .resideInAPackage(EXEC)
            .should()
            .dependOnClassesThat()
            .resideInAPackage(PLAN)
            .because("a member that runs tasks has no Calcite on its class path");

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

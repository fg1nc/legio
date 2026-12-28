package io.fginc.legio.server;

import static com.tngtech.archunit.lang.syntax.ArchRuleDefinition.fields;
import static com.tngtech.archunit.lang.syntax.ArchRuleDefinition.noClasses;
import static com.tngtech.archunit.library.GeneralCodingRules.ACCESS_STANDARD_STREAMS;

import com.tngtech.archunit.core.importer.Location;
import com.tngtech.archunit.junit.AnalyzeClasses;
import com.tngtech.archunit.junit.ArchTest;
import com.tngtech.archunit.junit.LocationProvider;
import com.tngtech.archunit.lang.ArchRule;
import java.util.Set;

/**
 * An application module uses Legio like any application: through {@code io.fginc.legio} and
 * {@code io.fginc.legio.spi}, never {@code io.fginc.legio.internal}. The rules cover the classes of this module,
 * the core's own packages excluded.
 */
@AnalyzeClasses(locations = ServerArchitectureTest.Server.class)
class ServerArchitectureTest {

    /** Where the server was loaded from: its classes, or its jar when it runs with its test fixtures. */
    static final class Server implements LocationProvider {
        @Override
        public Set<Location> get(Class<?> testClass) {
            return Set.of(Location.of(
                    LegioServer.class.getProtectionDomain().getCodeSource().getLocation()));
        }
    }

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
    static final ArchRule NO_MUTABLE_STATIC_STATE = fields().that()
            .areDeclaredInClassesThat()
            .resideOutsideOfPackages(CORE)
            .and()
            .areStatic()
            .should()
            .beFinal()
            .because("no singleton, no mutable static state (ARCHITECTURE.md §2)");

    @ArchTest
    static final ArchRule NO_STANDARD_STREAMS = noClasses()
            .that()
            .resideOutsideOfPackages(CORE)
            .and()
            .doNotHaveSimpleName("ServerCommandLine")
            .should(ACCESS_STANDARD_STREAMS)
            .because("the server logs through slf4j, never System.out or System.err; only its command line answers"
                    + " there, before a node or a log exists");
}

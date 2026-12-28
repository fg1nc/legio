package io.fginc.legio;

import static com.tngtech.archunit.base.DescribedPredicate.describe;
import static com.tngtech.archunit.base.DescribedPredicate.not;
import static com.tngtech.archunit.core.domain.JavaClass.Predicates.resideInAPackage;
import static com.tngtech.archunit.core.domain.JavaClass.Predicates.resideInAnyPackage;
import static com.tngtech.archunit.core.domain.properties.HasModifiers.Predicates.modifier;
import static com.tngtech.archunit.lang.syntax.ArchRuleDefinition.fields;
import static com.tngtech.archunit.lang.syntax.ArchRuleDefinition.members;
import static com.tngtech.archunit.lang.syntax.ArchRuleDefinition.noClasses;
import static com.tngtech.archunit.library.Architectures.layeredArchitecture;
import static com.tngtech.archunit.library.GeneralCodingRules.NO_CLASSES_SHOULD_ACCESS_STANDARD_STREAMS;
import static com.tngtech.archunit.library.dependencies.SlicesRuleDefinition.slices;

import com.tngtech.archunit.base.DescribedPredicate;
import com.tngtech.archunit.core.domain.JavaClass;
import com.tngtech.archunit.core.domain.JavaMember;
import com.tngtech.archunit.core.domain.JavaModifier;
import com.tngtech.archunit.core.importer.Location;
import com.tngtech.archunit.junit.AnalyzeClasses;
import com.tngtech.archunit.junit.ArchTest;
import com.tngtech.archunit.junit.LocationProvider;
import com.tngtech.archunit.lang.ArchCondition;
import com.tngtech.archunit.lang.ArchRule;
import com.tngtech.archunit.lang.ConditionEvents;
import com.tngtech.archunit.lang.SimpleConditionEvent;
import com.tngtech.archunit.library.Architectures.LayeredArchitecture;
import com.tngtech.archunit.library.dependencies.SliceAssignment;
import com.tngtech.archunit.library.dependencies.SliceIdentifier;
import java.util.List;
import java.util.Set;
import java.util.stream.Collectors;
import java.util.stream.Stream;

/**
 * The dependency rules of ARCHITECTURE.md, section 2, checked with ArchUnit on the compiled main
 * classes of the core (test classes excluded).
 *
 * <ul>
 *   <li>Layers, from top to bottom: api, node, crypto, nearcache, data, partition, cluster, net. A
 *       layer only uses the layers below it.</li>
 *   <li>{@code spi}, {@code time}, {@code store} and {@code serial} serve every layer and use none;
 *       {@code spi}, public, uses nothing else of Legio.</li>
 *   <li>The api only sees {@code internal.node}, {@code Maps} and
 *       {@code MapOperation} in {@code internal.data}, and the engine contracts.</li>
 *   <li>Outside the api, only its value types, its configuration and its exception are seen
 *       ({@link #API_VALUES}). They form a unit of their own, which uses nothing but {@code spi},
 *       {@code time} and {@code store}: the api package as a whole is used from inside only
 *       through them, so the layering has no cycle.</li>
 *   <li>No cycle between these units. A new package fails {@link #LAYERS} until it gets a place
 *       here and in ARCHITECTURE.md.</li>
 * </ul>
 *
 * The rules are built for a root package so that {@link ArchitectureViolationsTest} can run them on
 * fixtures under {@code io.fginc.legio.archfixture} that break each of them. The test fixtures
 * ({@code io.fginc.legio.testing}, contract tests for other modules) are test code too.
 */
@AnalyzeClasses(locations = ArchitectureTest.CoreAndApi.class)
class ArchitectureTest {

    /** Analyze both full production outputs, excluding fixtures and providers on the test runtime class path. */
    static final class CoreAndApi implements LocationProvider {
        @Override
        public Set<Location> get(Class<?> testClass) {
            return Set.of(
                    Location.of(LegioNode.class
                            .getProtectionDomain()
                            .getCodeSource()
                            .getLocation()),
                    Location.of(io.fginc.legio.api.Legio.class
                            .getProtectionDomain()
                            .getCodeSource()
                            .getLocation()));
        }
    }

    /** Simple names of the api classes seen from inside, with their nested classes. */
    static final Set<String> API_VALUES = Set.of(
            "Member",
            "LegioConfig",
            "TlsConfig",
            "TlsMaterial",
            "Pem",
            "TlsStatus",
            "MapConfig",
            "MapStoreConfig",
            "MapStats",
            "MapTraffic",
            "TcpStats",
            "TcpLinkStats",
            "KeyActivity",
            "NearCacheConfig",
            "NearCacheStats",
            "LegioException",
            "QuorumException",
            "UnknownOutcomeException",
            "QuorumInfo",
            "ClusterInfo",
            "ClusterState",
            "CpGroupInfo",
            "CpSnapshot",
            "MemberInfo",
            "JvmInfo",
            "TaskActivity",
            "PartitionInfo",
            "MapInfo",
            "MapSummary",
            "MigrationInfo",
            "Redundancy",
            "Topology",
            "PlacementInfo",
            "MaintenanceStatus",
            "MaintenancePreview",
            "PersistenceInfo",
            "BackupInfo",
            "RestoreMode",
            "Consistency",
            "ReplicaState");

    /** The internal layers below the api, from top to bottom. */
    static final List<String> INTERNAL_LAYERS =
            List.of("node", "crypto", "nearcache", "data", "partition", "cluster", "net");

    /** The internal packages every layer may use. */
    static final List<String> INTERNAL_SHARED = List.of("time", "store", "serial");

    private static final String ROOT = "io.fginc.legio";

    @ArchTest
    static final ArchRule LAYERS = layers(ROOT);

    @ArchTest
    static final ArchRule API_SEES_ONLY_ENTRY_POINTS = apiSeesOnlyEntryPoints(ROOT);

    @ArchTest
    static final ArchRule ENGINES_OUTSIDE_CORE = enginesOutsideCore(ROOT);

    @ArchTest
    static final ArchRule CRYPTO_SEES_ONLY_MAPS = cryptoSeesOnlyMaps(ROOT);

    @ArchTest
    static final ArchRule NO_CYCLES = noCycles(ROOT);

    @ArchTest
    static final ArchRule PUBLIC_API_EXPOSES_NO_INTERNAL_TYPE = publicApiExposesNoInternalType(ROOT);

    @ArchTest
    static final ArchRule NO_MUTABLE_STATIC_STATE = noMutableStaticState(ROOT);

    @ArchTest
    static final ArchRule NO_STANDARD_STREAMS = NO_CLASSES_SHOULD_ACCESS_STANDARD_STREAMS.because(
            "the core logs through System.Logger only and leaves the console to the application (ARCHITECTURE.md §2)");

    /**
     * The layer order and the shared packages. Only dependencies on classes under {@code root}
     * count (the JDK is free), but all of them do: a dependency on a package with no place in the
     * layering is a violation, and so is a class outside every layer.
     */
    static ArchRule layers(String root) {
        List<String> shared =
                Stream.concat(Stream.of("spi"), INTERNAL_SHARED.stream()).toList();
        LayeredArchitecture architecture = layeredArchitecture()
                .consideringOnlyDependenciesInAnyPackage(root + "..")
                .ensureAllClassesAreContainedInArchitecture()
                .layer("api")
                .definedBy(api(root))
                .layer("api values")
                .definedBy(apiValues(root))
                .layer("map protocol")
                .definedBy(root + ".api.protocol")
                .layer("engine")
                .definedBy(root + ".engine")
                .layer("spi")
                .definedBy(root + ".spi..");
        for (String name : concat(INTERNAL_LAYERS, INTERNAL_SHARED)) {
            architecture = architecture.layer(name).definedBy(internal(root, name) + "..");
        }
        architecture = architecture
                .whereLayer("api")
                .mayNotBeAccessedByAnyLayer()
                .whereLayer("api")
                .mayOnlyAccessLayers(array(concat(List.of("engine", "api values", "node", "data"), shared)))
                .whereLayer("api values")
                .mayOnlyAccessLayers("spi", "time", "store")
                .whereLayer("map protocol")
                .mayOnlyAccessLayers("api values")
                .whereLayer("map protocol")
                .mayNotBeAccessedByAnyLayer();
        for (int i = 0; i < INTERNAL_LAYERS.size(); i++) {
            List<String> below = INTERNAL_LAYERS.subList(i + 1, INTERNAL_LAYERS.size());
            architecture = architecture
                    .whereLayer(INTERNAL_LAYERS.get(i))
                    .mayOnlyAccessLayers(array(concat(
                            concat(below, shared),
                            Set.of("node", "net").contains(INTERNAL_LAYERS.get(i))
                                    ? List.of("api values", "engine")
                                    : List.of("api values"))));
        }
        for (String name : INTERNAL_SHARED) {
            List<String> others = shared.stream().filter(s -> !s.equals(name)).toList();
            architecture =
                    architecture.whereLayer(name).mayOnlyAccessLayers(array(concat(others, List.of("api values"))));
        }
        return architecture
                .whereLayer("engine")
                .mayOnlyAccessLayers("api values", "spi")
                .whereLayer("spi")
                .mayNotAccessAnyLayer()
                .because("a layer only uses the layers below it; spi, time, store and serial use no layer, and spi"
                        + " uses nothing of Legio; the inside only sees the api's value types, configuration and"
                        + " exception, and these use only spi, time and store (ARCHITECTURE.md §2)");
    }

    /** The api uses just four entry points in the data layer. */
    static ArchRule apiSeesOnlyEntryPoints(String root) {
        String data = internal(root, "data");
        var entryPoints = topLevelIn(Set.of(data + ".Maps", data + ".MapOperation"));
        return noClasses()
                .that(api(root))
                .should()
                .dependOnClassesThat(resideInAPackage(data + "..").and(not(entryPoints)))
                .because("the api only sees Maps and MapOperation in internal.data (ARCHITECTURE.md §2)");
    }

    static ArchRule enginesOutsideCore(String root) {
        String[] engines = Stream.of(
                        "compute",
                        "dataset",
                        "stream",
                        "files",
                        "coordination",
                        "operations",
                        "raft",
                        "cp",
                        "query",
                        "persistence")
                .flatMap(name -> Stream.of(root + "." + name + "..", internal(root, name) + ".."))
                .toArray(String[]::new);
        return noClasses()
                .should()
                .resideInAnyPackage(engines)
                .because("the storage jars must not contain optional engines or their service views");
    }

    /**
     * Encryption and the near caches wrap the maps the api and the files use, and nothing else of
     * the data layer.
     */
    static ArchRule cryptoSeesOnlyMaps(String root) {
        DescribedPredicate<JavaClass> maps =
                topLevelIn(Set.of(internal(root, "data") + ".Maps", internal(root, "data") + ".MapOperation"));
        return noClasses()
                .that()
                .resideInAnyPackage(internal(root, "crypto") + "..", internal(root, "nearcache") + "..")
                .should()
                .dependOnClassesThat(
                        resideInAPackage(internal(root, "data") + "..").and(not(maps)))
                .because("internal.crypto and internal.nearcache only see Maps and MapOperation of internal.data"
                        + " (ARCHITECTURE.md §2)");
    }

    /** No cycle between the units of the layering, the api's value types counting as their own unit. */
    static ArchRule noCycles(String root) {
        return slices().assignedFrom(units(root))
                .should()
                .beFreeOfCycles()
                .because("there is no cycle between packages (ARCHITECTURE.md §2)");
    }

    /**
     * Public and protected members of the exported packages name
     * no internal type: {@code internal} can change at any release, so it never leaks into a
     * signature an application compiles against.
     */
    static ArchRule publicApiExposesNoInternalType(String root) {
        return members()
                .that()
                .areDeclaredInClassesThat(exported(root))
                .and(isVisibleOutside())
                .should(exposeNoTypeIn(root + ".internal.."))
                .because("io.fginc.legio.internal can change at any release (ARCHITECTURE.md §2, module-info)");
    }

    /**
     * Static fields are final. The one piece of JVM-wide state, the {@code legio:} file system
     * provider the JDK instantiates once, keeps it in instance fields.
     */
    static ArchRule noMutableStaticState(String root) {
        return fields().that()
                .areDeclaredInClassesThat()
                .resideInAPackage(root + "..")
                .and()
                .areStatic()
                .should()
                .beFinal()
                .because("no singleton, no mutable static state (ARCHITECTURE.md §2)");
    }

    /** The unit of a class in the layering: its package below {@code root}, or the api values. */
    private static SliceAssignment units(String root) {
        DescribedPredicate<JavaClass> values = apiValues(root);
        return new SliceAssignment() {
            @Override
            public SliceIdentifier getIdentifierOf(JavaClass javaClass) {
                String pkg = javaClass.getPackageName();
                // Keep io.fginc.legio.api distinct from the facade in io.fginc.legio.
                if (pkg.equals(root + ".api.protocol")) return SliceIdentifier.of("map protocol");
                if (pkg.equals(root + ".api")) return SliceIdentifier.of("portable api");
                if (pkg.equals(root)) {
                    return SliceIdentifier.of(values.test(javaClass) ? "api values" : "api");
                }
                if (pkg.startsWith(root + ".")) {
                    String rest = pkg.substring(root.length() + 1);
                    return SliceIdentifier.of(rest.startsWith("internal.") ? rest.substring(9) : rest);
                }
                return SliceIdentifier.ignore();
            }

            @Override
            public String getDescription() {
                return "units of the layering under " + root;
            }
        };
    }

    /** The api classes of {@code root}, without its value types. */
    private static DescribedPredicate<JavaClass> api(String root) {
        return resideInAPackage(root).and(not(apiValues(root))).as("the api");
    }

    /** {@link #API_VALUES} in {@code root}, nested classes included. */
    static DescribedPredicate<JavaClass> apiValues(String root) {
        return topLevelIn(API_VALUES.stream().map(name -> root + "." + name).collect(Collectors.toSet()))
                .or(resideInAPackage(root + ".api"))
                .as("the api's value types and portable contract");
    }

    /** Classes whose outermost class has one of these fully qualified names. */
    private static DescribedPredicate<JavaClass> topLevelIn(Set<String> names) {
        return describe("top-level class in " + names, c -> {
            String name = (c.isArray() ? c.getBaseComponentType() : c).getName();
            int nested = name.indexOf('$');
            return names.contains(nested < 0 ? name : name.substring(0, nested));
        });
    }

    private static DescribedPredicate<JavaClass> exported(String root) {
        return resideInAnyPackage(root, root + ".spi", root + ".engine", root + ".api", root + ".api.protocol")
                .and(modifier(JavaModifier.PUBLIC));
    }

    private static DescribedPredicate<JavaMember> isVisibleOutside() {
        return describe(
                "are public or protected",
                m -> m.getModifiers().contains(JavaModifier.PUBLIC)
                        || m.getModifiers().contains(JavaModifier.PROTECTED));
    }

    private static ArchCondition<JavaMember> exposeNoTypeIn(String packageIdentifier) {
        DescribedPredicate<JavaClass> internal = resideInAPackage(packageIdentifier);
        return new ArchCondition<>("expose no type in " + packageIdentifier) {
            @Override
            public void check(JavaMember member, ConditionEvents events) {
                // Raw parameter and return types alone hide e.g. List<? extends internal.Type>.
                for (JavaClass type : member.getAllInvolvedRawTypes()) {
                    JavaClass base = type.isArray() ? type.getBaseComponentType() : type;
                    if (internal.test(base)) {
                        events.add(SimpleConditionEvent.violated(
                                member, "<" + member.getFullName() + "> exposes <" + base.getName() + ">"));
                    }
                }
            }
        };
    }

    private static String internal(String root, String name) {
        return root + ".internal." + name;
    }

    private static List<String> concat(List<String> a, List<String> b) {
        return Stream.concat(a.stream(), b.stream()).toList();
    }

    private static String[] array(List<String> names) {
        return names.toArray(String[]::new);
    }
}

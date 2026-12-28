package io.fginc.legio;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.tngtech.archunit.core.domain.JavaClasses;
import com.tngtech.archunit.core.importer.ClassFileImporter;
import com.tngtech.archunit.lang.ArchRule;
import java.util.List;
import org.junit.jupiter.api.Test;

/**
 * The rules of {@link ArchitectureTest} catch each kind of violation: they run on the fixtures of
 * {@code io.fginc.legio.archfixture}, a copy of the core's layout where each class breaks a rule once,
 * next to dependencies the rules allow.
 */
class ArchitectureViolationsTest {

    private static final String ROOT = "io.fginc.legio.archfixture";
    private static final JavaClasses FIXTURES = new ClassFileImporter().importPackages(ROOT);

    @Test
    void theLayersCatchEachWrongDependency() {
        List<String> found = details(ArchitectureTest.layers(ROOT));

        // a layer only uses the layers below it
        assertViolation(found, "internal.net.Wire", "internal.cluster.Membership");
        // the api cannot reach the partition layer
        assertViolation(found, "Legio", "internal.partition.PartitionTable");
        // the inside only sees the api's value types
        assertViolation(found, "internal.data.Maps", "Legio");
        assertViolation(found, "internal.data.Maps", "api.protocol.MapWire");
        assertViolation(found, "api.protocol.MapWire", "internal.data.Maps");
        assertAllowed(found, "api.protocol.MapWire", "Member");
        // the api's value types use only spi, time and store
        assertViolation(found, "Member", "internal.cluster.ClusterView");
        // spi, time, store and serial use no layer; spi uses nothing of Legio
        assertViolation(found, "spi.Address", "internal.time.Tick");
        assertViolation(found, "internal.time.Tick", "internal.node.Node");
        assertViolation(found, "internal.serial.Codec", "internal.data.Maps");
        // a package with no place in the layering
        assertTrue(
                found.stream().anyMatch(d -> d.contains(ROOT + ".internal.extra.Stray") && d.contains("not contained")),
                () -> String.join("\n", found));

        assertAllowed(found, "Legio", "internal.node.Node");
        assertAllowed(found, "Legio", "internal.data.Maps");
        assertAllowed(found, "internal.data.Maps", "Member");
        assertAllowed(found, "internal.store.Slot", "internal.time.Tick");
        assertAllowed(found, "internal.serial.Codec", "spi.Address");
    }

    @Test
    void theApiSeesOnlyTheEntryPointsOfData() {
        List<String> found = details(ArchitectureTest.apiSeesOnlyEntryPoints(ROOT));

        assertViolation(found, "Legio", "internal.data.Replica");
        assertAllowed(found, "Legio", "internal.data.Maps");
    }

    @Test
    void storageCannotEmbedAnEngine() {
        var found = details(ArchitectureTest.enginesOutsideCore(ROOT));
        for (String engine : List.of(
                "internal.files.FileTree",
                "internal.compute.Compute",
                "internal.dataset.Engine",
                "stream.StreamService")) {
            assertTrue(found.stream().anyMatch(d -> d.contains(ROOT + "." + engine)), () -> String.join("\n", found));
        }
    }

    @Test
    void cryptoSeesOnlyMapsInData() {
        List<String> found = details(ArchitectureTest.cryptoSeesOnlyMaps(ROOT));

        assertViolation(found, "internal.crypto.SealedMaps", "internal.data.Replica");
        assertAllowed(found, "internal.crypto.SealedMaps", "internal.data.Maps");
    }

    @Test
    void cyclesAreCaught() {
        List<String> found = details(ArchitectureTest.noCycles(ROOT));

        assertTrue(
                found.stream()
                        .anyMatch(d -> d.replaceAll("\\s+", " ").contains("Slice api -> Slice data -> Slice api")),
                () -> String.join("\n", found));
        assertTrue(
                found.stream()
                        .anyMatch(d -> d.replaceAll("\\s+", " ").contains("Slice store -> Slice time -> Slice store")),
                () -> String.join("\n", found));
    }

    @Test
    void thePublicApiExposesNoInternalType() {
        assertViolation(
                details(ArchitectureTest.publicApiExposesNoInternalType(ROOT)),
                "Legio.table()",
                "internal.partition.PartitionTable");
    }

    @Test
    void thePublicApiRejectsNestedInternalTypesEvenAfterErasure() {
        var found = details(ArchitectureTest.publicApiExposesNoInternalType(ROOT));
        String internal = "internal.partition.PartitionTable";
        assertViolation(found, "Legio.tables", internal);
        assertViolation(found, "Legio.index()", internal);
        assertViolation(found, "Legio.replace(java.util.List)", internal);
        assertAllowed(found, "Legio.privateTables()", internal);
        assertTrue(found.stream().noneMatch(d -> d.contains("Legio.names()")));
    }

    @Test
    void staticFieldsAreFinal() {
        List<String> found = details(ArchitectureTest.noMutableStaticState(ROOT));

        assertEquals(1, found.size(), () -> String.join("\n", found));
        assertTrue(found.getFirst().contains(ROOT + ".Legio.instances"), found::getFirst);
    }

    private static List<String> details(ArchRule rule) {
        return rule.evaluate(FIXTURES).getFailureReport().getDetails();
    }

    /** Some line reports {@code ROOT + from} depending on {@code ROOT + to}. */
    private static void assertViolation(List<String> details, String from, String to) {
        assertTrue(
                reports(details, from, to),
                () -> from + " -> " + to + " not reported in:\n" + String.join("\n", details));
    }

    private static void assertAllowed(List<String> details, String from, String to) {
        assertTrue(!reports(details, from, to), () -> from + " -> " + to + " reported");
    }

    private static boolean reports(List<String> details, String from, String to) {
        String origin = "<" + ROOT + "." + from;
        String target = "<" + ROOT + "." + to;
        return details.stream().anyMatch(d -> {
            int o = d.indexOf(origin);
            return o >= 0 && d.indexOf(target, o + origin.length()) >= 0;
        });
    }
}

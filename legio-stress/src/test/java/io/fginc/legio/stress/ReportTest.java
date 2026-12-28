package io.fginc.legio.stress;

import static org.junit.jupiter.api.Assertions.*;

import io.fginc.legio.chaos.History;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.List;
import javax.xml.parsers.DocumentBuilderFactory;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class ReportTest {
    private static final Comparison.Limits LIMITS = new Comparison.Limits(15, 30, 2000);

    private static Results.Step step(String name, int clients, long start, long count, long p99) {
        var all = new Results.OpStats("all", count, 1, 500, p99, p99 * 2);
        return new Results.Step(
                name, clients, start, 10, List.of(all, new Results.OpStats("map.put", count, 1, 500, p99, p99 * 2)));
    }

    private static Results results(long count, long p99, int lost, String faultStatus) {
        var results = new Results();
        results.meta.put("version", "1.1.0-rc1");
        results.meta.put("note", "é = a:b");
        results.ramp.add(step("×8", 8, 0, count / 2, p99));
        results.ramp.add(step("×16", 16, 10, count, p99));
        results.plateau = step("plateau", 16, 20, count, p99 * 3);
        var fault = new Fault(Fault.Kind.VM_CRASH, Duration.ZERO, Duration.ofSeconds(5), 2, 1);
        results.faults.add(new Fault.Outcome(fault, faultStatus, 21, 26, 3.5, 7, ""));
        results.samples.add(new Sample(5, "vm1/1", 120, 1L << 30));
        results.opsPerSecond = new long[] {1, 2, 3, 4, 5, 6, 7, 8, 9, 10};
        results.errorsPerSecond = new long[10];
        results.verification = new History.Report(100, 100, 2, lost, 0, 0, 0);
        return results;
    }

    @Test
    void theSummarySurvivesItsFile() throws Exception {
        var summary = results(10_000, 4000, 0, "réussie").summary();
        assertEquals(summary, Results.parse(Results.text(summary)));
        assertEquals("1000.0", summary.getProperty("summary.peakThroughput"));
        assertEquals("16", summary.getProperty("summary.saturationConcurrency"));
    }

    @Test
    void lossesFaultsAndRegressionsHaveTheirExitCode() {
        var before = results(10_000, 4000, 0, "réussie").summary();
        var good = results(9000, 5000, 0, "réussie");
        assertEquals(Stress.PASSED, Stress.exitCode(good, Comparison.of(before, good.summary(), LIMITS)));
        assertEquals(Stress.PASSED, Stress.exitCode(good, null));
        var slow = results(8000, 4000, 0, "réussie");
        assertEquals(Stress.REGRESSION, Stress.exitCode(slow, Comparison.of(before, slow.summary(), LIMITS)));
        var late = results(10_000, 6500, 0, "réussie");
        assertEquals(Stress.REGRESSION, Stress.exitCode(late, Comparison.of(before, late.summary(), LIMITS)));
        assertEquals(Stress.FAILED, Stress.exitCode(results(10_000, 4000, 1, "réussie"), null));
        assertEquals(Stress.FAILED, Stress.exitCode(results(10_000, 4000, 0, "échec"), null));
    }

    @Test
    void aSmallRiseOfAFastOperationIsNoise() {
        var before = results(10_000, 1000, 0, "réussie").summary();
        assertTrue(Comparison.of(before, results(10_000, 2500, 0, "réussie").summary(), LIMITS)
                .passed());
    }

    @Test
    void theReportAndItsChartsAreWritten(@TempDir Path dir) throws Exception {
        var results = results(10_000, 4000, 2, "réussie");
        Report.write(dir, results, null, "Pas de référence.");
        String report = Files.readString(dir.resolve("report.md"));
        assertTrue(report.contains("**Verdict : échec.**"), report);
        assertTrue(report.contains("2 perdue(s)"), report);
        assertTrue(report.contains("Pas de référence."), report);
        assertEquals("vm2 ↔ vm1", new Fault(Fault.Kind.PARTITION, Duration.ZERO, Duration.ZERO, 2, 1).victims());
        assertEquals(results.summary(), Results.read(dir.resolve("stress.properties")));
        for (String chart : List.of("throughput.svg", "latency.svg", "memory.svg"))
            assertEquals(
                    "svg",
                    DocumentBuilderFactory.newInstance()
                            .newDocumentBuilder()
                            .parse(dir.resolve(chart).toFile())
                            .getDocumentElement()
                            .getTagName());
    }
}

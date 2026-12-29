package io.fginc.legio.benchmark;

import com.sun.management.OperatingSystemMXBean;
import java.lang.management.ManagementFactory;
import java.util.Collection;
import java.util.List;
import org.openjdk.jmh.infra.BenchmarkParams;
import org.openjdk.jmh.infra.IterationParams;
import org.openjdk.jmh.profile.InternalProfiler;
import org.openjdk.jmh.results.AggregationPolicy;
import org.openjdk.jmh.results.IterationResult;
import org.openjdk.jmh.results.Result;
import org.openjdk.jmh.results.ScalarResult;

/**
 * A JMH profiler: the processors kept busy, on average, by the data members, by the load process and
 * by the other programs of the machine. The last one tells the iterations that were disturbed.
 */
public final class Processors implements InternalProfiler {
    private final OperatingSystemMXBean os = (OperatingSystemMXBean) ManagementFactory.getOperatingSystemMXBean();
    private long start;
    private long members;
    private long load;

    @Override
    public String getDescription() {
        return "Processors used by the members, the load process and the other programs";
    }

    @Override
    public void beforeIteration(BenchmarkParams benchmark, IterationParams iteration) {
        members = memberTime();
        load = os.getProcessCpuTime();
        os.getCpuLoad(); // the next call covers the time since this one
        start = System.nanoTime();
    }

    @Override
    @SuppressWarnings("rawtypes") // JMH's own signature
    public Collection<? extends Result> afterIteration(
            BenchmarkParams benchmark, IterationParams iteration, IterationResult result) {
        if (Cluster.current() == null) return List.of(); // stopped at the end of the last iteration
        double elapsed = System.nanoTime() - start;
        double machine = os.getCpuLoad() * Comparison.MACHINE_PROCESSORS;
        double loadCpus = (os.getProcessCpuTime() - load) / elapsed;
        double memberCpus = (memberTime() - members) / elapsed;
        return List.of(
                result("cpus.members", memberCpus),
                result("cpus.load", loadCpus),
                result("cpus.others", Math.max(0, machine - loadCpus - memberCpus)));
    }

    private static long memberTime() {
        Cluster cluster = Cluster.current();
        return cluster == null ? 0 : cluster.cpu();
    }

    private static ScalarResult result(String name, double value) {
        return new ScalarResult(name, value, "cpus", AggregationPolicy.AVG);
    }
}

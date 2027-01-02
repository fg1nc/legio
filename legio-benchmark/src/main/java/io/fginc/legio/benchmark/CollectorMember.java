package io.fginc.legio.benchmark;

import com.sun.management.OperatingSystemMXBean;
import io.fginc.legio.ClusterExecutor;
import io.fginc.legio.LegioConfig;
import io.fginc.legio.LegioNode;
import io.fginc.legio.Mandatum;
import io.fginc.legio.PartitionMapper;
import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStreamReader;
import java.lang.management.ManagementFactory;
import java.math.BigDecimal;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.HashMap;
import java.util.Map;
import java.util.stream.IntStream;
import java.util.stream.Stream;

/**
 * A data member of {@link Collectors}, in its own JVM: it holds data and runs the computations. It
 * answers the questions written on its standard input, and stops when that input closes.
 */
final class CollectorMember {
    private CollectorMember() {}

    static LegioNode start(String cluster, int firstPort, int index, boolean data) {
        return LegioNode.start(LegioConfig.builder()
                .clusterName(cluster)
                .persistIdentity(false)
                .banner(false)
                .multicast(false)
                .bindAddress("127.0.0.1")
                .publicAddress("127.0.0.1")
                .port(firstPort + index)
                .portAutoIncrement(false)
                .seeds(IntStream.range(0, Collectors.MEMBERS)
                        .mapToObj(i -> "127.0.0.1:" + (firstPort + i))
                        .toArray(String[]::new))
                .liteMember(!data)
                .service(ClusterExecutor.SERVICE)
                .javaSerializationAllow("io.fginc.legio.benchmark.*")
                .build());
    }

    public static void main(String[] args) throws IOException {
        LegioNode node = start(args[0], Integer.parseInt(args[1]), Integer.parseInt(args[2]), true);
        System.out.println("started");
        var os = (OperatingSystemMXBean) ManagementFactory.getOperatingSystemMXBean();
        var in = new BufferedReader(new InputStreamReader(System.in));
        for (String line = in.readLine(); line != null; line = in.readLine()) {
            System.out.println(
                    switch (line) {
                        case "cpu" -> os.getProcessCpuTime();
                        case "rss" -> residentBytes();
                        default -> node.members().size() == Integer.parseInt(line) && node.isReady() ? 1 : 0;
                    });
        }
        node.close();
        System.exit(0);
    }

    private static long residentBytes() throws IOException {
        Path status = Path.of("/proc/self/status");
        if (Files.exists(status)) {
            try (Stream<String> lines = Files.lines(status)) {
                String line =
                        lines.filter(l -> l.startsWith("VmRSS:")).findFirst().orElseThrow();
                return Long.parseLong(line.replaceAll("\\D", "")) * 1024;
            }
        }
        Process ps = new ProcessBuilder(
                        "ps",
                        "-o",
                        "rss=",
                        "-p",
                        Long.toString(ProcessHandle.current().pid()))
                .start();
        return Long.parseLong(new String(ps.getInputStream().readAllBytes()).strip()) * 1024;
    }

    /** One account of the ledger, as text, as a file import would leave it. */
    static String account(int i) {
        return "branch-" + i % 1000 + ";account " + i + ";" + BigDecimal.valueOf(i * 7919L % 1_000_003, 2);
    }

    /** The total of each branch, in cents: what every computation must return, to the cent. */
    static Map<String, Long> expected(int accounts) {
        var totals = new HashMap<String, Long>();
        for (int i = 0; i < accounts; i++) totals.merge("branch-" + i % 1000, i * 7919L % 1_000_003, Long::sum);
        return totals;
    }

    /** Parses the accounts of one partition and adds them up by branch: many short-lived objects. */
    static final class Totals implements PartitionMapper<String, String, HashMap<String, Long>> {
        private static final long serialVersionUID = 1;

        @Override
        public HashMap<String, Long> map(Stream<Map.Entry<String, String>> entries) {
            var totals = new HashMap<String, Long>();
            entries.forEach(e -> {
                String[] fields = e.getValue().split(";");
                totals.merge(
                        fields[0], new BigDecimal(fields[2]).unscaledValue().longValueExact(), Long::sum);
            });
            return totals;
        }
    }

    static final class Add implements Mandatum.Reducer<HashMap<String, Long>> {
        private static final long serialVersionUID = 1;

        @Override
        public HashMap<String, Long> apply(HashMap<String, Long> a, HashMap<String, Long> b) {
            var sum = new HashMap<>(a);
            b.forEach((branch, cents) -> sum.merge(branch, cents, Long::sum));
            return sum;
        }
    }
}

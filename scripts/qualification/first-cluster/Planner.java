import io.fginc.legio.LegioConfig;
import io.fginc.legio.LegioNode;
import io.fginc.legio.dataset.api.Datasets;
import io.fginc.legio.dataset.client.DatasetClient;
import io.fginc.legio.dataset.parquet.ParquetSource;
import io.fginc.legio.files.api.LegioFiles;
import io.fginc.legio.sql.LegioSql;
import java.math.BigDecimal;
import java.util.Set;
import java.util.concurrent.TimeUnit;

/// F plans SQL and reads metadata. It has no Dataset, Compute, Coordination or Streaming engine.
final class Planner {
    public static void main(String[] args) throws Exception {
        var config = LegioConfig.builder().clusterName(args[0]).nodeId("F").bindAddress("127.0.0.1")
                .partitionCount(17).backupCount(1).multicast(false).persistIdentity(false).banner(false)
                .seeds(args[1]).liteMember(true).service(LegioFiles.SERVICE).build();
        try (var caller = LegioNode.start(config)) {
            long start = System.nanoTime();
            while (!caller.isReady() || caller.serviceDirectory().targets(Datasets.SERVICE).size() != 3) {
                if (System.nanoTime() - start > TimeUnit.SECONDS.toNanos(30)) throw new AssertionError("Missing workers");
                Thread.sleep(25);
            }
            var datasets = DatasetClient.connect(caller);
            var job = LegioSql.on(datasets)
                    .withTable("ventes", ParquetSource.of("legio:/data/ventes.parquet").byRowGroup())
                    .query("SELECT SUM(montant) AS total FROM ventes WHERE ville = 'Lyon'")
                    .rows().collectTracked();
            var rows = job.result().get(30, TimeUnit.SECONDS);
            var state = datasets.job(job.id()).orElseThrow();
            var workers = state.stages().stream().flatMap(stage -> stage.doneBy().keySet().stream())
                    .map(member -> member.uuid()).collect(java.util.stream.Collectors.toSet());
            if (rows.size() != 1 || new BigDecimal(rows.getFirst().get("total").toString()).longValueExact() != 10
                    || !workers.contains("C") || !Set.of("C","E").containsAll(workers) || state.coordinator().equals("F"))
                throw new AssertionError("Unexpected remote SQL " + rows + " " + state);
            System.err.println("F: remote SQL total=10 coordinator=" + state.coordinator() + " workers=" + workers);
            System.out.println("done");
            if (System.in.read() != 1) throw new AssertionError("B disappeared");
        }
    }
}

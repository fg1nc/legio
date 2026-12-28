import io.fginc.legio.LegioConfig;
import io.fginc.legio.LegioNode;
import io.fginc.legio.Member;
import io.fginc.legio.api.Compute;
import io.fginc.legio.dataset.api.DatasetJob;
import io.fginc.legio.dataset.api.Datasets;
import io.fginc.legio.dataset.parquet.ParquetCodec;
import io.fginc.legio.dataset.parquet.ParquetSchema;
import io.fginc.legio.dataset.parquet.ParquetSource;
import io.fginc.legio.dataset.parquet.ParquetType;
import io.fginc.legio.dataset.parquet.ParquetWriter;
import io.fginc.legio.files.api.LegioFiles;
import io.fginc.legio.spi.ServiceDirectory.Capability;
import io.fginc.legio.sql.LegioSql;
import java.math.BigDecimal;
import java.net.URI;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;

/** The only executor equipped to read Parquet on legio: paths. */
final class Worker {
    public static void main(String[] args) throws Exception {
        var config = LegioConfig.builder().clusterName(args[0]).nodeId("C").bindAddress("127.0.0.1")
                .partitionCount(17).backupCount(1).multicast(false).persistIdentity(false).banner(false)
                .seeds(args[1]).liteMember(true).service(Datasets.SERVICE).service(LegioFiles.SERVICE).build();
        try (var c = LegioNode.start(config)) {
            int members = Integer.parseInt(args[2]);
            long start = System.nanoTime();
            while (!c.isReady() || c.members().size() != members || c.info().dataMembers().size() != 2
                    || c.serviceDirectory().targets(Datasets.SERVICE).size() != members - 2) {
                if (System.nanoTime() - start > TimeUnit.SECONDS.toNanos(30)) {
                    throw new AssertionError("C did not join A and B");
                }
                Thread.sleep(25);
            }
            if (!c.localMember().lite()) throw new AssertionError("C stores partitions");
            // Neither possible primary has legio-compute on its module path.
            c.map("labels").put("fruit", "pom");
            var change = c.compute().executeOnKey("labels", "fruit", new Compute.Processor(Compute.Mutation.APPEND, "me"));
            var plan = new Compute.Query("labels", "this = 'pomme'", List.of("__key"), null, null, null);
            var rows = c.compute().query(plan, null, 1).rows();
            if (!"pom".equals(change.previous()) || rows.size() != 1
                    || !"fruit".equals(rows.getFirst().values().getFirst().value())) {
                throw new AssertionError("Atomic edit or query failed on storage-only primary");
            }
            System.err.println("C: remote edit and query on storage-only primary OK");
            long count = Datasets.on(c).fromMap("prix").values().count();
            if (count != 1L) throw new AssertionError("Unexpected count " + count);
            System.err.println("C: prix count=1");
            var required = Set.of(new Capability("dataset.sql", 1),
                    new Capability("dataset.parquet", 1), LegioFiles.SERVICE);
            var candidates = c.serviceDirectory().targets(Datasets.SERVICE, required);
            if (candidates.size() != 1 || !candidates.getFirst().uuid().equals("C")) {
                throw new AssertionError("Unexpected Parquet candidates " + candidates);
            }
            queryParquet(c);
            System.out.println("done");
            if (System.in.read() != 1) throw new AssertionError("B disappeared");
        }
    }

    private static void queryParquet(LegioNode node) throws Exception {
        String file = "legio:/data/ventes.parquet";
        var schema = ParquetSchema.of(
                ParquetSchema.required("ville", ParquetType.STRING),
                ParquetSchema.required("montant", ParquetType.INT64));
        try (var writer = new ParquetWriter(
                LegioFiles.on(node, "data").newOutputStream("ventes.parquet"), schema, ParquetCodec.SNAPPY, 2)) {
            writer.write(List.of("Lyon", 3L));
            writer.write(List.of("Paris", 100L));
            writer.write(List.of("Lyon", 7L));
        }
        if (Files.size(Path.of(URI.create(file))) <= 0) throw new AssertionError("Empty file");
        var scan = Datasets.on(node).read(ParquetSource.of(file).byRowGroup()).collectTracked();
        if (scan.result().get(30, TimeUnit.SECONDS).size() != 3) throw new AssertionError("Incomplete scan");
        var read = Datasets.on(node).job(scan.id()).orElseThrow();
        var readers = read.stages().getFirst().doneBy().keySet().stream().map(Member::uuid).collect(Collectors.toSet());
        if (read.status() != DatasetJob.Status.SUCCEEDED || read.stages().size() != 1
                || read.stages().getFirst().done() != 2 || !readers.equals(Set.of("C"))) {
            throw new AssertionError("Unexpected Parquet scan " + read);
        }
        var job = LegioSql.on(Datasets.on(node))
                .withTable("ventes", ParquetSource.of(file).byRowGroup())
                .query("SELECT COUNT(*) AS nb, SUM(montant) AS total FROM ventes WHERE ville = 'Lyon'")
                .rows().collectTracked();
        var rows = job.result().get(30, TimeUnit.SECONDS);
        if (rows.size() != 1 || new BigDecimal(rows.getFirst().get("nb").toString()).longValueExact() != 2
                || new BigDecimal(rows.getFirst().get("total").toString()).longValueExact() != 10) {
            throw new AssertionError("Unexpected SQL result " + rows);
        }
        var result = Datasets.on(node).job(job.id()).orElseThrow();
        var workers = result.stages().stream().flatMap(stage -> stage.doneBy().keySet().stream())
                .map(Member::uuid).collect(Collectors.toSet());
        if (result.status() != DatasetJob.Status.SUCCEEDED || !workers.contains("C")
                || !Set.of("C", "E").containsAll(workers)) {
            throw new AssertionError("Unexpected execution " + result);
        }
        System.err.println("C: SQL " + file + " Lyon count=2 total=10 readers=" + readers + " workers=" + workers);
    }
}

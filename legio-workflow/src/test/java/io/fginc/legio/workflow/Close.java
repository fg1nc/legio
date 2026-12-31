package io.fginc.legio.workflow;

import app.flow.Exposure;
import app.flow.Loss;
import app.flow.Position;
import app.flow.Report;
import app.flow.ReportRows;
import io.fginc.legio.LegioConfig;
import io.fginc.legio.LegioNode;
import io.fginc.legio.MemberContext;
import io.fginc.legio.TestPorts;
import io.fginc.legio.batch.Batch;
import io.fginc.legio.batch.FrozenCode;
import io.fginc.legio.batch.Snapshot;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;

/// The workflow of the tests: `losses` and `exposure` read `positions`, `report` reads both, `publish`
/// exports it, `alone` reads `rates`.
record Close(
        String code, String positions, String rates, long seed, String desk, double factor, long to, String target) {
    static final Batch.Credits CREDITS = new Batch.Credits(4, 1_000_000, 100_000);
    static final Close USUAL = new Close(digest('c'), digest('1'), digest('2'), 42, "rates", 1.5, 100, "daily");

    static String digest(char digit) {
        return String.valueOf(digit).repeat(64);
    }

    static Snapshot snapshot(String map, String digest) {
        return new Snapshot(map + "/v1", map, 10, digest);
    }

    Workflow build() {
        var workflow = Workflow.named("close", new FrozenCode(code));
        var positions =
                workflow.input("positions", snapshot("positions", this.positions), String.class, Position.class);
        var rates = workflow.input("rates", snapshot("rates", this.rates), String.class, Position.class);
        var losses = workflow.batch("losses", 0, to, new Loss(seed, desk, positions), CREDITS);
        var exposure = workflow.dataset("exposure", new Exposure(factor, positions));
        var report = workflow.dataset("report", new Report(losses, exposure));
        workflow.export("publish", new ReportRows(report), "reporting", target);
        workflow.dataset("alone", new Exposure(1, rates));
        return workflow.build();
    }

    static List<String> keys(Workflow workflow) {
        return workflow.steps().stream()
                .map(step -> step.name() + "=" + step.key())
                .toList();
    }

    /// A member that only gives its serialization filter.
    static LegioNode member(String... allowed) throws Exception {
        return LegioNode.start(LegioConfig.builder()
                .clusterName(UUID.randomUUID().toString())
                .port(TestPorts.free(1)[0])
                .portAutoIncrement(false)
                .bindAddress("127.0.0.1")
                .publicAddress("127.0.0.1")
                .multicast(false)
                .banner(false)
                .javaSerializationAllow(allowed)
                .build());
    }

    /// In another JVM: builds the same workflow, reads the one of the first argument, and writes the keys of
    /// both to the second.
    public static void main(String[] args) throws Exception {
        var lines = new ArrayList<>(keys(USUAL.build()));
        var decoded = Definition.decode(Files.readAllBytes(Path.of(args[0])));
        try (var node = member("app.flow.*")) {
            decoded.verify(MemberContext.of(node), Close.class.getClassLoader());
        }
        lines.addAll(keys(new Workflow(decoded)));
        Files.write(Path.of(args[1]), lines);
    }
}

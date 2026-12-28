package io.fginc.legio.examples.cluster;

import io.fginc.legio.Redundancy;
import io.fginc.legio.cli.Cli;
import io.fginc.legio.cli.ExitCode;
import io.fginc.legio.examples.DemoCluster;
import io.fginc.legio.examples.DemoOutput;
import io.fginc.legio.examples.Demos;
import io.fginc.legio.examples.Expect;
import io.fginc.legio.server.HttpApi;
import java.io.ByteArrayOutputStream;
import java.io.InputStream;
import java.io.PrintStream;
import java.nio.charset.StandardCharsets;
import java.util.Map;

/** Observe the same node before and after the missing backup arrives: {@code ./gradlew demo -Pdemo=doctor}. */
public final class DoctorDemo {
    private DoctorDemo() {}

    public static void main(String[] args) throws Exception {
        Demos.main("doctor");
    }

    public static void run(DemoOutput out) throws Exception {
        try (var cluster = DemoCluster.withSlots(2)) {
            var first = cluster.start(0);
            try (var api = HttpApi.local(first)) {
                out.step("legio doctor with one data member and one backup requested");
                diagnose(out, api, ExitCode.DEGRADED);

                out.step("Start a second data member, wait for the copies and run the same check");
                var second = cluster.start(1);
                cluster.awaitMembers(2, first, second);
                DemoCluster.awaitRedundancy(first, Redundancy.SAFE);
                diagnose(out, api, ExitCode.OK);
            }
        }
    }

    private static void diagnose(DemoOutput out, HttpApi api, ExitCode expected) {
        var env = Map.of("LEGIO_SERVER", "http://127.0.0.1:" + api.port());
        var buffer = new ByteArrayOutputStream();
        try (var stream = new PrintStream(buffer, true, StandardCharsets.UTF_8)) {
            var result = new Cli(env, InputStream.nullInputStream(), stream, stream).run("doctor");
            out.println(buffer.toString(StandardCharsets.UTF_8).stripTrailing());
            out.printf("Exit code %d", result.code());
            Expect.that(result == expected, "doctor should report " + expected);
        }
    }
}

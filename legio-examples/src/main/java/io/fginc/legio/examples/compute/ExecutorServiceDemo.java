package io.fginc.legio.examples.compute;

import io.fginc.legio.LegioNode;
import io.fginc.legio.examples.DemoCluster;
import io.fginc.legio.examples.DemoOutput;
import io.fginc.legio.examples.Demos;
import io.fginc.legio.examples.Expect;
import java.io.Serializable;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.Callable;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;

/**
 * Run the same Java callables locally and across three executor JVMs. Each task
 * carries just two integers. The result includes the process id so we can check where it ran.
 * The application is a lite member and closes only its adapter after reading the results.
 *
 * <p>Run it: {@code ./gradlew demo -Pdemo=executor-service}.
 */
public final class ExecutorServiceDemo {

    private ExecutorServiceDemo() {}

    public static void main(String[] args) throws Exception {
        Demos.main("executor-service");
    }

    record Result(long cents, long pid) {}

    record Price(int units, int cents) implements Callable<Result>, Serializable {
        @Override
        public Result call() {
            return new Result((long) units * cents, ProcessHandle.current().pid());
        }
    }

    private static List<Result> prices(ExecutorService executor, List<Price> items) throws Exception {
        List<Result> results = new ArrayList<>();
        for (var answer : executor.invokeAll(items)) results.add(answer.get());
        return results;
    }

    public static void run(DemoOutput out) throws Exception {
        List<Price> items = List.of(new Price(2, 500), new Price(3, 80), new Price(1, 200));
        out.step("Price three items with a local Java executor");
        List<Result> local;
        try (var executor = Executors.newVirtualThreadPerTaskExecutor()) {
            local = prices(executor, items);
        }
        long client = ProcessHandle.current().pid();
        Expect.that(local.stream().allMatch(r -> r.pid() == client), "all prices computed in the client JVM");
        out.println("  local prices in cents: " + local);

        out.step("Use the same callables on three executors, including a lite member");
        try (DemoCluster cluster = DemoCluster.withSlots(3)) {
            LegioNode app = cluster.start(0, config -> config.liteMember(true));
            cluster.startInChildJvms(Map.of(1, Map.of(), 2, Map.of()));
            cluster.awaitMembers(3, app);
            List<Result> remote;
            try (ExecutorService executor = app.executorService()) {
                remote = prices(executor, items);
            }
            out.println("  distributed prices in cents: " + remote);
            Expect.that(
                    remote.stream()
                            .map(Result::cents)
                            .toList()
                            .equals(local.stream().map(Result::cents).toList()),
                    "same prices in submission order");
            Expect.that(
                    remote.stream().anyMatch(r -> r.pid() == client)
                            && remote.stream().map(Result::pid).distinct().count() == 3,
                    "both data JVMs and the lite executor ran tasks");
            Expect.that(app.isReady(), "closing the adapter leaves its member running");
            app.shutdown(); // let the lite client leave before shutting down the last data JVM
        }
    }
}

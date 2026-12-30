package io.fginc.legio.examples.structures;

import io.fginc.legio.examples.DemoOutput;
import io.fginc.legio.examples.Demos;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.stream.IntStream;

/** A fills the only slot. B consumes the job and frees the slot for A. Then B takes many jobs at once. */
public final class WorkQueue {
    private WorkQueue() {}

    public static void main(String[] args) throws Exception {
        Demos.main("queue");
    }

    public static void run(DemoOutput out) throws Exception {
        Pair.run(out, "a queue of capacity 1 shared by a producer and a consumer", (a, b) -> {
            BlockingQueue<String> jobs = a.memberQueue("jobs", 1);
            jobs.put("invoice");
            Pair.show(out, false, jobs.offer("another"));
            Pair.show(out, "invoice", b.<String>memberQueue("jobs", 1).poll(5, TimeUnit.SECONDS));
            Pair.show(out, 1, jobs.remainingCapacity());

            out.step("300 jobs added by batches, then the first 100 taken in one operation");
            BlockingQueue<Integer> numbers = a.memberQueue("numbers", 1_000);
            numbers.addAll(IntStream.range(0, 300).boxed().toList());
            List<Integer> batch = new ArrayList<>();
            Pair.show(out, 100, b.<Integer>memberQueue("numbers", 1_000).drainTo(batch, 100));
            Pair.show(out, 99, batch.getLast());
            Pair.show(out, 200, numbers.size());
        });
    }
}

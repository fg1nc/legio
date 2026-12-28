package io.fginc.legio.examples.structures;

import io.fginc.legio.examples.DemoOutput;
import io.fginc.legio.examples.Demos;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.TimeUnit;

/** A fills the only slot. B consumes the job and frees the slot for A. */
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
        });
    }
}

package io.fginc.legio.nuntius;

import io.fginc.legio.api.Capabilities;
import io.fginc.legio.api.LegioCountDownLatch;
import io.fginc.legio.api.Services;
import io.fginc.legio.api.TextEntries;
import io.fginc.legio.api.protocol.ServiceWire;
import java.time.Duration;

/** A count down latch reached through a server, which waits for its client: one HTTP request per wait. */
record RemoteCountDownLatch(PortableCall call, String name) implements LegioCountDownLatch {

    RemoteCountDownLatch(Nuntius client, String name) {
        this(
                new PortableCall(
                        client,
                        "latch/",
                        Capabilities.COUNT_DOWN_LATCH,
                        "the latch " + name,
                        "a second count down could count for another party"),
                name);
    }

    @Override
    public boolean trySetCount(int count) {
        return call.now(
                "try-set-count",
                true,
                answer -> ServiceWire.flag(PortableCall.value(answer)),
                name,
                TextEntries.latchCount(count));
    }

    @Override
    public void countDown() {
        call.now("count-down", true, PortableCall::nothing, name);
    }

    @Override
    public int getCount() {
        return call.now("get-count", false, answer -> Integer.parseInt(PortableCall.value(answer)), name);
    }

    @Override
    public boolean await(Duration timeout) throws InterruptedException {
        int wait = Services.waitMillis(timeout);
        if (Thread.interrupted()) throw new InterruptedException();
        return call.waiting("await", false, wait, answer -> ServiceWire.flag(PortableCall.value(answer)), name, wait);
    }
}

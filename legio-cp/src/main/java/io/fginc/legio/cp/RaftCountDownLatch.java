package io.fginc.legio.cp;

import io.fginc.legio.api.LegioCountDownLatch;
import io.fginc.legio.api.Services;
import io.fginc.legio.api.TextEntries;
import java.time.Duration;

/** A latch of the CP group. Arguments are checked here, before anything is sent. */
final class RaftCountDownLatch implements LegioCountDownLatch {
    private final String name;
    private final CpStructures structures;

    RaftCountDownLatch(String name, CpStructures structures) {
        this.name = CpStructuresProtocol.checkedName(TextEntries.mapName(name));
        this.structures = structures;
    }

    @Override
    public boolean trySetCount(int count) {
        return structures.trySetCount(name, TextEntries.latchCount(count));
    }

    @Override
    public void countDown() {
        structures.countDown(name);
    }

    @Override
    public int getCount() {
        return structures.getCount(name);
    }

    @Override
    public boolean await(Duration timeout) throws InterruptedException {
        return structures.awaitLatch(name, Duration.ofMillis(Services.waitMillis(timeout)));
    }
}

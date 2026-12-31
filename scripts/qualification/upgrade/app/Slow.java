package app;

import io.fginc.legio.batch.DurableBatch;

/** The function of the durable batches: reads the frozen copy of "texts", at a chosen pace. */
public record Slow(long pauseMillis) implements DurableBatch.Function<Long> {
    @Override
    public Long apply(long index, DurableBatch.Sources sources) throws Exception {
        Thread.sleep(pauseMillis);
        var texts = sources.<String, String>map("texts");
        return texts.get("t" + index % texts.size()).length() + index;
    }
}

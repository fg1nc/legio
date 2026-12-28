package io.fginc.legio.stream;

import io.fginc.legio.LegioNode;
import io.fginc.legio.api.*;
import io.fginc.legio.operations.StreamingOperations;
import io.fginc.legio.stream.api.StreamJob;
import io.fginc.legio.stream.api.Streams;
import io.fginc.legio.stream.api.TopicStreamSink;
import io.fginc.legio.stream.api.TopicStreamSource;
import io.fginc.legio.stream.api.WatermarkStrategy;
import java.util.*;
import java.util.concurrent.*;

record StreamingAdapter(LegioNode node) implements StreamingOperations {
    private static Stream stream(StreamJob v) {
        return v == null ? null : new Stream(v.id(), v.name(), v.status().name(), v.error());
    }

    public Stream startStream(Pipeline plan) {
        String prefix = plan.prefix();
        var source = Streams.on(node)
                .from(TopicStreamSource.<String>of(plan.source(), plan.sourceCapacity()), WatermarkStrategy.none());
        return stream(source.filter(value -> value.startsWith(prefix))
                .to(TopicStreamSink.<String>of(plan.destination(), plan.destinationCapacity()))
                .start(plan.name()));
    }

    public List<Stream> streams() {
        return Streams.on(node).jobs().stream().map(StreamingAdapter::stream).toList();
    }

    public Stream stream(String id) {
        return stream(Streams.on(node).job(id));
    }

    public void cancelStream(String id) {
        var job = Streams.on(node).job(id);
        if (job == null) throw new IllegalArgumentException("Unknown stream");
        job.cancel();
    }
}

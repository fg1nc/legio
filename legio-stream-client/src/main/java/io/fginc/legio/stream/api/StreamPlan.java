package io.fginc.legio.stream.api;

import io.fginc.legio.spi.ServiceDirectory.Capability;
import java.io.Serializable;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;

/**
 * What a {@link DataStream} computes: its source, then its steps in order. It travels to the
 * members with Java serialization, like the functions it holds. A {@link KeyBy} cuts the steps into
 * operators: those before it run chained in the source's subtasks, those after it in subtasks that
 * receive the elements by the hash of their key.
 */
record StreamPlan(StreamSource<?, ?> source, WatermarkStrategy<?> watermarks, List<Step> steps, byte[] seed)
        implements Serializable {

    StreamPlan(StreamSource<?, ?> source, WatermarkStrategy<?> watermarks, List<Step> steps) {
        this(source, watermarks, steps, null);
    }

    StreamPlan {
        steps = List.copyOf(steps);
    }

    /** Every operator receives the entire serialized plan, including late-output sinks. */
    Set<Capability> requirements() {
        Set<Capability> requirements = new HashSet<>(source.requirements());
        for (Step step : steps) {
            if (step instanceof SinkStep sink) requirements.addAll(sink.sink().requirements());
            if (step instanceof WindowStep window && window.late() != null) {
                requirements.addAll(window.late().requirements());
            }
        }
        return Set.copyOf(requirements);
    }

    /** This plan with {@code step} at the end. */
    StreamPlan then(Step step) {
        List<Step> more = new ArrayList<>(steps);
        more.add(step);
        return new StreamPlan(source, watermarks, more);
    }

    /** The steps of operator {@code operator}: those before the first key-by for 0, and so on. */
    List<List<Step>> operators() {
        List<List<Step>> operators = new ArrayList<>();
        List<Step> current = new ArrayList<>();
        for (Step step : steps) {
            if (step instanceof KeyBy) {
                operators.add(current);
                current = new ArrayList<>();
            }
            current.add(step);
        }
        operators.add(current);
        return operators;
    }

    /** One step of a stream. */
    sealed interface Step extends Serializable {}

    /** Each element turned into {@code function(element)}. */
    record MapStep(java.util.function.Function<Object, Object> function) implements Step {}

    /** The elements that pass {@code predicate}. */
    record FilterStep(java.util.function.Predicate<Object> predicate) implements Step {}

    /** Each element turned into zero or more. */
    record FlatMapStep(java.util.function.Function<Object, Iterable<?>> function) implements Step {}

    /** Elements go to the subtask of the hash of {@code key(element)}. */
    record KeyBy(java.util.function.Function<Object, Object> key) implements Step {}

    /** Elements written to {@code sink} and passed on downstream. */
    record SinkStep(StreamSink<Object> sink) implements Step {}

    /**
     * Each key's elements cut into {@code windows}; each window gives {@code aggregator}'s result
     * when it fires. Late elements go to {@code late} when set, and are counted and dropped
     * otherwise.
     */
    record WindowStep(
            Windows windows,
            long allowedLateness,
            StreamAggregator<Object, Object, Object> aggregator,
            StreamSink<Object> late)
            implements Step {}

    /** Each element handled by {@code function} with its key's state. */
    record ProcessStep(KeyedProcessFunction<Object, Object, Object> function) implements Step {}
}

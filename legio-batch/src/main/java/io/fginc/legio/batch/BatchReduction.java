package io.fginc.legio.batch;

import io.fginc.legio.LegioNode;
import java.math.BigDecimal;
import java.util.Objects;
import java.util.concurrent.ExecutionException;
import java.util.function.BiFunction;

/// Ordered reductions on the submitting thread. Only the batch function travels to workers.
public final class BatchReduction {
    private BatchReduction() {}

    /// Folds successful values in ascending absolute index order, starting at initial.
    /// For deterministic inputs and a deterministic step, packet boundaries and response
    /// order cannot affect the result. A failed index stops the run with an IllegalStateException.
    /// A mutable initial value may already contain changes when the run fails.
    public static <T, A> A fold(
            Batch<T> batch, LegioNode node, Batch.Credits credits, A initial, BiFunction<A, ? super T, A> step)
            throws InterruptedException, ExecutionException {
        Objects.requireNonNull(step, "step");
        class State {
            A value = initial;

            void accept(Batch.Result<T> result) {
                if (result instanceof Batch.Failure<T> failure) {
                    throw new IllegalStateException(
                            "Batch index " + failure.index() + " failed: " + failure.type() + ": " + failure.message());
                }
                value = step.apply(value, ((Batch.Value<T>) result).value());
            }
        }
        var state = new State();
        batch.run(node, credits, state::accept);
        return state.value;
    }

    /// Sums finite doubles exactly before one final rounding to double. Exact zero becomes
    /// positive zero. Rejects nulls and non-finite inputs, and throws ArithmeticException
    /// if the final rounded result overflows. No intermediate partial sum is rounded.
    public static double sum(Batch<Double> batch, LegioNode node, Batch.Credits credits)
            throws InterruptedException, ExecutionException {
        BigDecimal total = fold(batch, node, credits, BigDecimal.ZERO, (acc, value) -> {
            if (value == null || !Double.isFinite(value)) {
                throw new IllegalArgumentException("Expected a finite double");
            }
            // Preserve the actual binary value, including subnormals, not its shortest decimal rendering.
            return acc.add(new BigDecimal(value.doubleValue()));
        });
        double result = total.doubleValue();
        if (!Double.isFinite(result)) throw new ArithmeticException("Batch sum overflow");
        return result;
    }
}

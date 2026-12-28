package io.fginc.legio.dataset.client;

import static org.junit.jupiter.api.Assertions.*;

import io.fginc.legio.dataset.api.JobPlan;
import io.fginc.legio.dataset.api.JobResult;
import io.fginc.legio.dataset.api.Record;
import io.fginc.legio.dataset.client.protocol.DatasetWire;
import io.fginc.legio.engine.Codec;
import io.fginc.legio.engine.TaskFailure;
import java.io.UncheckedIOException;
import java.util.Arrays;
import java.util.List;
import org.junit.jupiter.api.Test;

class DatasetWireTest {
    @Test
    void refusesTrailingAndTruncatedPlans() {
        var stage = new JobPlan.Stage(
                0, 1, List.of(new JobPlan.MapInput("items")), new JobPlan.ResultOutput(), new byte[] {2});
        var plan = new JobPlan(List.of(stage), List.of("items"));
        byte[] request = Codec.encode(out -> {
            out.writeUTF("job");
            plan.write(out);
        });
        assertArrayEquals(plan.encode(), DatasetWire.request(request).plan().encode());
        for (int length : new int[] {request.length - 1, request.length + 1}) {
            assertThrows(UncheckedIOException.class, () -> DatasetWire.request(Arrays.copyOf(request, length)));
        }
    }

    @Test
    void resultsRespectTheReplyBudgetIncludingFraming() {
        var item = new Record(null, new byte[] {3});
        var result = new JobResult(List.of(List.of(), List.of(item)), List.of(new byte[] {1, 2}));
        Codec.Writer write = out -> DatasetWire.writeResult(out, result);
        var bytes = DatasetWire.success(100, write);
        assertArrayEquals(bytes, DatasetWire.success(bytes.length, write));
        assertThrows(IllegalArgumentException.class, () -> DatasetWire.success(bytes.length - 1, write));
        var read = DatasetWire.reply(bytes, DatasetWire::readResult);
        assertTrue(read.parts().getFirst().isEmpty());
        assertArrayEquals(item.value(), read.parts().getLast().getFirst().value());
        assertArrayEquals(result.sideData().getFirst(), read.sideData().getFirst());
        assertThrows(
                UncheckedIOException.class,
                () -> DatasetWire.reply(Arrays.copyOf(bytes, bytes.length + 1), DatasetWire::readResult));
        var excessive = DatasetWire.success(10, out -> out.writeInt(Integer.MAX_VALUE));
        assertThrows(UncheckedIOException.class, () -> DatasetWire.reply(excessive, DatasetWire::readResult));
    }

    @Test
    void preservesTaskFailureWithoutDecodingApplicationTypes() {
        byte[] original = {2, 4, 8};
        var bytes = DatasetWire.failure(new TaskFailure("failed", original));
        var failure = assertThrows(TaskFailure.class, () -> DatasetWire.reply(bytes, DatasetWire::readResult));
        assertArrayEquals(original, failure.exception());
    }
}

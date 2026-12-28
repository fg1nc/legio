package io.fginc.legio.internal.data;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import io.fginc.legio.MemberInfo;
import io.fginc.legio.PartitionInfo;
import io.fginc.legio.internal.data.DataMessages.StorageReport;
import io.fginc.legio.spi.BoundedInput;
import java.io.ByteArrayOutputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;

class PartitionLoadWireTest {
    @Test
    void appendedCountersRoundTripAndLegacyReportsHaveNoData() throws IOException {
        var report = new StorageReport(
                List.of(),
                List.of(),
                MemberInfo.OffHeap.NONE,
                5,
                Map.of(2, new PartitionInfo.Load(4200, 509), 4, new PartitionInfo.Load(0, 0)));
        var bytes = new ByteArrayOutputStream();
        report.write(new DataOutputStream(bytes));
        var packet = bytes.toByteArray();
        var reader = StorageReport.TYPE.reader();
        assertEquals(report, reader.read(new BoundedInput(packet)));
        int previousLength = packet.length - 4 - 20 * report.loads().size();
        assertEquals(
                new StorageReport(List.of(), List.of(), MemberInfo.OffHeap.NONE, 5),
                reader.read(new BoundedInput(packet, 0, previousLength)));
        assertThrows(IOException.class, () -> reader.read(new BoundedInput(packet, 0, packet.length - 1)));
        packet[previousLength] = 127;
        assertThrows(IOException.class, () -> reader.read(new BoundedInput(packet)));
    }
}

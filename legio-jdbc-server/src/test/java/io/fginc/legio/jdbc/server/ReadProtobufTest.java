package io.fginc.legio.jdbc.server;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.io.IOException;
import java.util.List;
import org.apache.calcite.avatica.ColumnMetaData;
import org.apache.calcite.avatica.Meta;
import org.apache.calcite.avatica.proto.Common;
import org.apache.calcite.avatica.proto.Requests;
import org.apache.calcite.avatica.remote.Service;
import org.apache.calcite.avatica.remote.TypedValue;
import org.junit.jupiter.api.Test;

class ReadProtobufTest {
    @Test
    void dropsClientSignatureBeforeDecodingButKeepsHandleParametersAndPageSize() throws IOException {
        var codec = new ReadProtobuf();
        var handle = new Meta.StatementHandle("a", 19, null);
        var values = List.of(TypedValue.ofLocal(ColumnMetaData.Rep.INTEGER, 7));
        var request = new Service.ExecuteRequest(handle, values, 42);
        var wire = Common.WireMessage.parseFrom(codec.serializeRequest(request));
        var body = Requests.ExecuteRequest.parseFrom(wire.getWrappedMessage()).toBuilder();
        body.getStatementHandleBuilder()
                .getSignatureBuilder()
                .getCursorFactoryBuilder()
                .setClassName("unavailable.client.Cursor");
        var encoded =
                wire.toBuilder().setWrappedMessage(body.build().toByteString()).build();
        var parsed = assertInstanceOf(Service.ExecuteRequest.class, codec.parseRequest(encoded.toByteArray()));
        assertNull(parsed.statementHandle.signature);
        assertEquals(request, parsed);
    }

    @Test
    void requiresAHandleForExecutionAndPreservesOrdinaryRequests() throws IOException {
        var codec = new ReadProtobuf();
        var missing = codec.serializeRequest(new Service.ExecuteRequest(null, List.of(), 1));
        assertThrows(IOException.class, () -> codec.parseRequest(missing));
        var prepare = new Service.PrepareRequest("session", "SELECT id FROM items", -1);
        assertEquals(prepare, codec.parseRequest(codec.serializeRequest(prepare)));
    }
}

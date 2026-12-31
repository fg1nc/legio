package io.fginc.legio.jdbc.server;

import java.io.IOException;
import org.apache.calcite.avatica.proto.Common;
import org.apache.calcite.avatica.proto.Requests;
import org.apache.calcite.avatica.remote.ProtobufTranslationImpl;
import org.apache.calcite.avatica.remote.Service;

/** Decode only the statement identity and arguments of a prepared execution. */
final class ReadProtobuf extends ProtobufTranslationImpl {
    @Override
    public Service.Request parseRequest(byte[] bytes) throws IOException {
        var wire = Common.WireMessage.parseFrom(bytes);
        if (!Requests.ExecuteRequest.class.getName().equals(wire.getName())) {
            return super.parseRequest(bytes);
        }
        // In Avatica 1.28 only ExecuteRequest carries a statement signature. Avatica's
        // CursorFactory.fromProto may load a class named by that signature before ReadMeta
        // even sees the handle. Use the signature stored on the server at prepare time.
        var request = Requests.ExecuteRequest.parseFrom(wire.getWrappedMessage());
        if (!request.hasStatementHandle()) throw new IOException("Missing JDBC statement handle");
        if (!request.getStatementHandle().hasSignature()) return super.parseRequest(bytes);
        var handle = request.getStatementHandle().toBuilder().clearSignature();
        var sanitized = request.toBuilder().setStatementHandle(handle).build();
        var envelope =
                wire.toBuilder().setWrappedMessage(sanitized.toByteString()).build();
        return super.parseRequest(envelope.toByteArray());
    }
}

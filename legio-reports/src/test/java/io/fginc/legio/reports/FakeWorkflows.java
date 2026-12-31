package io.fginc.legio.reports;

import io.fginc.legio.spi.MemberService;
import io.fginc.legio.spi.ServiceDirectory.Capability;
import java.nio.charset.StandardCharsets;

/// Answers as the workflow service does, for a member that has no workflow module.
public final class FakeWorkflows implements MemberService {
    static final Capability SERVICE = new Capability("workflow", 1);
    static final String LIST = "{\"total\":1,\"workflows\":[{\"id\":\"close\"}]}";

    @Override
    public Capability capability() {
        return SERVICE;
    }

    @Override
    public byte[] handle(Request request) {
        String id = new String(request.payload(), StandardCharsets.UTF_8);
        String answer = switch (request.operation()) {
            case "workflow-list-v1" -> LIST;
            case "workflow-history-v1" -> {
                if (id.equals("silent")) throw new IllegalStateException("private-error");
                yield id.equals("close") ? "{\"id\":\"close\"}" : "";
            }
            default -> throw new IllegalArgumentException(request.operation());
        };
        return answer.getBytes(StandardCharsets.UTF_8);
    }
}

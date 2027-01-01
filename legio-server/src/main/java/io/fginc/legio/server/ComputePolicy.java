package io.fginc.legio.server;

import io.fginc.legio.compute.protocol.ComputeScheduling;
import java.util.HashMap;

final class ComputePolicy {
    private ComputePolicy() {}

    static ComputeScheduling parse(String value) {
        try {
            String[] groups = value.split(";", -1);
            if (groups.length < 2) throw new IllegalArgumentException("Expected at least one application");
            var callers = new HashMap<String, String>();
            var applications = new HashMap<String, ComputeScheduling.Limit>();
            for (int i = 1; i < groups.length; i++) {
                String[] parts = groups[i].strip().split(":", -1);
                if (parts.length != 4)
                    throw new IllegalArgumentException("Expected application:priority:slots:member[,member]");
                String name = parts[0];
                var limit = new ComputeScheduling.Limit(Integer.parseInt(parts[1]), Integer.parseInt(parts[2]));
                if (applications.put(name, limit) != null) throw new IllegalArgumentException("Duplicate application");
                for (String id : parts[3].split(",", -1)) {
                    if (callers.put(id, name) != null) throw new IllegalArgumentException("Duplicate member");
                }
            }
            return new ComputeScheduling(callers, applications, Integer.parseInt(groups[0]));
        } catch (IllegalArgumentException e) {
            throw new IllegalArgumentException("Invalid LEGIO_COMPUTE_POLICY: " + e.getMessage(), e);
        }
    }
}

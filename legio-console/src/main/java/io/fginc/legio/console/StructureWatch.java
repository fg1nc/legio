package io.fginc.legio.console;

import io.fginc.legio.cli.LegioClient;
import java.lang.reflect.InvocationHandler;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Proxy;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * Remembers the counters, sets, queues and topics that the full-screen console's commands named,
 * with the capacity they used, so that its structures panel can follow them: the public API does not
 * list the structures of a cluster, only their number per kind is known ({@link TuiSnapshot}).
 *
 * <p>Follow service views and remember a structure only after a successful operation.
 */
final class StructureWatch {

    /** A structure named by a command; {@code capacity} is 0 for counters and sets. */
    record Watched(String kind, String name, int capacity) {}

    private final Map<String, Watched> watched = new LinkedHashMap<>();

    LegioClient client(LegioClient client) {
        return wrap(LegioClient.class, client, null);
    }

    private <T> T wrap(Class<T> type, Object target, Watched structure) {
        InvocationHandler handler = (proxy, method, args) -> {
            Object result;
            try {
                result = method.invoke(target, args);
            } catch (InvocationTargetException e) {
                throw e.getCause();
            }
            if (structure != null) {
                synchronized (this) {
                    watched.put(structure.kind() + " " + structure.name(), structure);
                }
            } else if (result instanceof io.fginc.legio.api.Legio services) {
                return wrap(io.fginc.legio.api.Legio.class, services, null);
            } else if (type == io.fginc.legio.api.Legio.class) {
                String kind = switch (method.getName()) {
                    case "counter", "queue", "topic" -> method.getName();
                    case "crdtSet" -> "set";
                    default -> null;
                };
                if (kind != null) {
                    int capacity = args.length > 1 ? (int) args[1] : kind.equals("queue") ? Integer.MAX_VALUE : 0;
                    return wrap(method.getReturnType(), result, new Watched(kind, (String) args[0], capacity));
                }
            }
            return result;
        };
        return type.cast(Proxy.newProxyInstance(type.getClassLoader(), new Class<?>[] {type}, handler));
    }

    synchronized List<Watched> watched() {
        return new ArrayList<>(watched.values());
    }
}

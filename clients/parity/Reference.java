import static java.nio.charset.StandardCharsets.UTF_8;

import io.fginc.legio.api.Legio;
import io.fginc.legio.api.Compute;
import io.fginc.legio.api.Coordination;
import io.fginc.legio.operations.ComputeWire;
import io.fginc.legio.api.Services;
import io.fginc.legio.api.Administration;
import io.fginc.legio.api.Observation;
import io.fginc.legio.operations.OperatorReports;
import io.fginc.legio.api.Codec;
import io.fginc.legio.api.CounterSession;
import io.fginc.legio.api.DistributedObjects;
import io.fginc.legio.api.Consistency;
import io.fginc.legio.api.LegioCountDownLatch;
import io.fginc.legio.api.LegioEntries;
import io.fginc.legio.api.LegioFeed;
import io.fginc.legio.api.LegioList;
import io.fginc.legio.api.LegioQueue;
import io.fginc.legio.api.LegioRingBuffer;
import io.fginc.legio.api.LegioSet;
import io.fginc.legio.api.LegioTopic;
import io.fginc.legio.api.TopicListener;
import io.fginc.legio.api.Registration;
import io.fginc.legio.api.Schedule;
import io.fginc.legio.api.SessionMap;
import io.fginc.legio.api.ItemListener;
import io.fginc.legio.api.MapListener;
import io.fginc.legio.api.MapFollower;
import io.fginc.legio.api.MapPage;
import io.fginc.legio.api.MapPredicate;
import io.fginc.legio.api.LegioMap;
import io.fginc.legio.api.LegioMultiMap;
import io.fginc.legio.api.LegioReference;
import io.fginc.legio.nuntius.HttpStatusException;
import io.fginc.legio.nuntius.Nuntius;
import java.io.BufferedReader;
import java.io.InputStreamReader;
import java.lang.reflect.*;
import java.net.URI;
import java.nio.file.Path;
import java.time.Duration;
import java.util.*;
import java.util.function.Consumer;
import java.util.stream.Collectors;

// Test driver only. The Python suite supplies the same tab-separated fixtures to both clients.
class Reference {
    static Object argument(Class<?> type, String value, List<String> events) {
        if (value.equals("<null>")) return null;
        if (type == io.fginc.legio.operations.DetachedBatches.BatchAction.class) return io.fginc.legio.operations.DetachedBatches.BatchAction.valueOf(value);
        if (type == Compute.Query.class) return ComputeWire.query(value);
        if (type == Compute.Processor.class) return ComputeWire.processor(value);
        if (type == io.fginc.legio.operations.StreamingOperations.Pipeline.class) return ComputeWire.pipeline(value);
        if (type == Compute.Destination.class) return ComputeWire.destination(value);
        if (type == Compute.Task.class) return ComputeWire.task(value);
        if (type == Schedule.class) return Schedule.parse(value);
        if (type == io.fginc.legio.operations.BatchOperations.Action.class) return io.fginc.legio.operations.BatchOperations.Action.valueOf(value);
        if (type == Observation.Target.class) return new Observation.Target(value,7);
        if (type == Administration.State.class) return Administration.State.valueOf(value);
        if (type == Administration.Restore.class) return Administration.Restore.valueOf(value);
        if (type == Administration.IndexType.class) return Administration.IndexType.valueOf(value);
        if (type == Observation.MapKind.class) return Observation.MapKind.valueOf(value);
        if (type == Observation.Columns.class) return Observation.Columns.valueOf(value);
        if (type == OperatorReports.Format.class) return OperatorReports.Format.valueOf(value);
        if (type == OperatorReports.View.class) return OperatorReports.View.valueOf(value);
        if (type == OperatorReports.MaintenanceAction.class) return OperatorReports.MaintenanceAction.valueOf(value);
        if (type == LegioRingBuffer.Overflow.class) return LegioRingBuffer.Overflow.valueOf(value);
        if (type == Consistency.class) return Consistency.valueOf(value);
        if (type == Codec.class) return value.equals("INTEGER") ? Codec.INTEGER : Codec.TEXT;
        if (type == Set.class) return new LinkedHashSet<>(List.of(value.split(",")));
        if (type == Map.class) {
            var entries = new LinkedHashMap<String,String>();
            for (String pair : value.split(",")) {
                String[] parts = pair.split("=", 2);
                entries.put(parts[0],parts[1]);
            }
            return entries;
        }
        if (type == String.class || type == Object.class) return value;
        if (type == boolean.class) return Boolean.valueOf(value);
        if (type == int.class || type == Integer.class) return Integer.valueOf(value);
        if (type == long.class || type == Long.class) return Long.valueOf(value);
        if (type == Duration.class) return Duration.ofMillis(Long.parseLong(value));
        if (type == Path.class) return Path.of(value);
        if (type == Path[].class) return Arrays.stream(value.split(",")).map(Path::of).toArray(Path[]::new);
        if (type == io.fginc.legio.operations.DurableSubmissions.DurableRequest.class)
            return io.fginc.legio.operations.DurableForm.request(io.fginc.legio.operations.DurableForm.parse(value));
        if (type == List.class) return value.isEmpty() ? List.of() : List.of(value.split(","));
        if (type == MapPredicate.class) return new MapPredicate(value);
        if (type == MapListener.class) return (MapListener<String, String>) event -> events.add(event.toString());
        if (type == ItemListener.class) return (ItemListener<Object>) event -> events.add(event.toString());
        if (type == MapFollower.class) return new MapFollower<String, String>() {
            @Override public void onEntry(int partition, String key, String value) { events.add(key); }
            @Override public void onRemoved(int partition, String key) { events.add(key); }
            @Override public void onStale(int partition) { events.add("stale"); }
            @Override public void onLoaded(int partition, int remaining) { events.add("loaded"); }
        };
        if (type == Consumer.class) return (Consumer<String>) events::add;
        if (type == TopicListener.class) return (TopicListener<Object>) message -> events.add(message.toString());
        throw new AssertionError(type);
    }

    static String signature(Method m, Class<?>[] params) {
        return m.getName() + Arrays.stream(params).map(Class::getSimpleName)
                .collect(Collectors.joining(",", "(", ")"));
    }

    /** The typed views use integers, and text for the keys of a CP map. */
    static Class<?> typed(String kind, int index) {
        return kind.equals("typedSessionMap") && index == 0 ? String.class : Integer.class;
    }

    static final Set<Class<?>> resources = new HashSet<>();

    static void collect(Map<String, Method> methods, String kind, Class<?> type, Class<?> contract) {
        resources.add(type);
        if (contract != null) resources.add(contract);
        for (var method : type.getMethods()) {
            if (method.getDeclaringClass() == Object.class || method.isSynthetic()) continue;
            // Single origins are exercised below, the pool by the real Java 17 consumer.
            if (Modifier.isStatic(method.getModifiers())
                    && Set.of("connect(URI)", "connect(URI,String)", "connect(String)", "connect(String,String)", "connect(List,String)").contains(signature(method, method.getParameterTypes())))
                continue;
            Class<?>[] params = method.getParameterTypes();
            // The fixture uses the text variants of the typed contracts.
            if (LegioEntries.class.isAssignableFrom(type) || type == LegioReference.class || Set.of("crdtSet", "queue", "topic", "multiMap", "ringBuffer", "list").contains(kind))
                Arrays.setAll(params, i -> params[i] == Object.class ? String.class : params[i]);
            if (kind.startsWith("typed"))
                Arrays.setAll(params, i -> params[i] != Object.class ? params[i] : typed(kind, i));
            String key = kind + "." + signature(method, params);
            if (methods.put(key, method) != null) throw new AssertionError("Ambiguous fixture: " + key);
        }
        if (contract == null) return;
        for (var m : contract.getMethods()) {
            String key = kind + "." + signature(m, m.getParameterTypes());
            if (!methods.containsKey(key)) throw new AssertionError("Missing portable operation: " + key);
        }
    }

    public static void main(String[] args) throws Exception {
        var methods = new HashMap<String, Method>();
        collect(methods, "client", Nuntius.class, Legio.class);
        collect(methods, "map", LegioMap.class, null);
        // Java futures over the requests of the synchronous methods: Python calls those from a thread pool.
        for (var name : Set.of("getAsync(String)", "putAsync(String,String)", "setAsync(String,String)",
                "removeAsync(String)", "deleteAsync(String)", "putAllAsync(Map)"))
            if (methods.remove("map." + name) == null) throw new AssertionError(name);
        collect(methods, "replicated", LegioEntries.class, null);
        collect(methods,"reports",OperatorReports.class,null);
        collect(methods,"workflows",io.fginc.legio.operations.WorkflowFiles.class,null);
        collect(methods,"compute",Compute.class,null);
        collect(methods,"compute",io.fginc.legio.operations.DetachedBatches.class,null);
        methods.remove("compute.on(Legio)");
        collect(methods,"compute",io.fginc.legio.operations.DurableSubmissions.class,null);
        methods.remove("compute.on(Legio)");
        collect(methods,"compute",io.fginc.legio.operations.BatchOperations.class,null);
        methods.remove("compute.on(Legio)");
        collect(methods,"compute",io.fginc.legio.operations.StreamingOperations.class,null);
        methods.remove("compute.on(Legio)");
        collect(methods,"compute",io.fginc.legio.operations.DurableTasks.class,null);
        methods.remove("compute.on(Legio)");
        // Service lookup is local. Verify each binding against the portable client.
        methods.remove("client.service(Class)");
        collect(methods,"reference",LegioReference.class,null);
        // Wraps a text reference in the caller's JVM. It is not a remote operation.
        methods.remove("reference.encoded(LegioReference,Codec)");
        collect(methods,"latch",LegioCountDownLatch.class,null);
        collect(methods,"objects",DistributedObjects.class,null);
        // The same requests, with the type and the name in one argument.
        methods.remove("objects.statistics(Ref)");
        methods.remove("objects.destroy(Ref)");
        collect(methods,"cp",Coordination.class,null);
        // leaseMillis validates the input to openSession. It is not a remote operation.
        methods.remove("cp.leaseMillis(Duration)");
        collect(methods,"counter",Services.Counter.class,null);
        collect(methods,"counterSession",CounterSession.class,null);
        methods.remove("counterSession.on(Copy)");
        collect(methods,"crdtSet",Services.StringSet.class,null);
        collect(methods,"queue",Services.Queue.class,null);
        collect(methods,"topic",Services.Topic.class,null);
        collect(methods,"ringBuffer",LegioRingBuffer.class,null);
        collect(methods,"list",LegioList.class,null);
        collect(methods,"typedSet",LegioSet.class,null);
        collect(methods,"typedQueue",LegioQueue.class,null);
        collect(methods,"typedTopic",LegioTopic.class,null);
        collect(methods,"typedSessionMap",SessionMap.class,null);
        collect(methods,"multiMap",LegioMultiMap.class,null);
        collect(methods,"files",io.fginc.legio.operations.FileAccess.Files.class,null);
        collect(methods,"observe",Observation.class,null);
        collect(methods,"admin",Administration.class,null);
        // Feed operations require a live connection. Both clients exercise them in server.py.
        var feed = new TreeMap<String, Method>();
        collect(feed,"feed",Services.Feed.class,null);
        if (!feed.keySet().equals(Set.of("feed.poll()","feed.close()"))) throw new AssertionError(feed);
        resources.add(LegioFeed.class);
        resources.add(LegioFeed.Message.class);
        var registration = new TreeMap<String, Method>();
        collect(registration,"registration",Registration.class,null);
        if (!registration.keySet().equals(Set.of("registration.close()"))) throw new AssertionError(registration);
        // A new resource must be covered itself, not just its factory method.
        for (var resource : resources) {
            for (var method : resource.getMethods()) {
                Class<?> result = method.getReturnType();
                if (result.isInterface() && Set.of("io.fginc.legio.api","io.fginc.legio.operations").contains(result.getPackageName()) && !resources.contains(result)) {
                    throw new AssertionError("Register parity cases for " + result.getName());
                }
            }
        }
        var pending = new TreeSet<>(methods.keySet());
        try (Legio anonymous = Nuntius.connect(URI.create(args[0]))) {
            io.fginc.legio.operations.DetachedBatches.on(anonymous);
            io.fginc.legio.operations.DurableSubmissions.on(anonymous);
            io.fginc.legio.operations.BatchOperations.on(anonymous);
            io.fginc.legio.operations.StreamingOperations.on(anonymous);
            io.fginc.legio.operations.DurableTasks.on(anonymous);
            io.fginc.legio.operations.FileAccess.on(anonymous);
            // No interface returns these contracts: find them on the object that implements them.
            for (var contract : anonymous.compute().getClass().getInterfaces())
                if (!resources.contains(contract)) throw new AssertionError("Register parity cases for " + contract.getName());
            if (!anonymous.map("cities").name().equals("cities")) throw new AssertionError();
        }
        var input = new BufferedReader(new InputStreamReader(System.in, UTF_8));
        for (String line; (line = input.readLine()) != null; ) {
            var fields = line.split("\t", -1);
            try (var client = Nuntius.connect(URI.create(args[0]), "test-token")) {
                Object target = switch (fields[0]) {
                    case "reports" -> client.reports();
                    case "workflows" -> client.workflows();
                    case "compute" -> client.compute();
                    case "cp" -> client.openSession(Duration.ofSeconds(30));
                    case "reference" -> client.atomicReference("a /é");
                    case "latch" -> client.countDownLatch("a /é");
                    case "map" -> client.map("a /é", Consistency.AVAILABLE);
                    case "replicated" -> client.replicatedMap("a /é");
                    case "counter" -> client.counter("a /é");
                    case "counterSession" -> client.counter("a /é").session();
                    case "crdtSet" -> client.crdtSet("a /é");
                    case "queue" -> client.queue("a /é",5);
                    case "topic" -> client.topic("a /é",5);
                    case "ringBuffer" -> client.ringBuffer("a /é",5);
                    case "list" -> client.list("a /é");
                    case "typedSet" -> client.crdtSet("typed", Codec.INTEGER);
                    case "typedQueue" -> client.queue("typed", 5, Codec.INTEGER);
                    case "typedTopic" -> client.topic("typed", 5, Codec.INTEGER);
                    case "typedSessionMap" -> client.openSession(Duration.ofSeconds(30)).map("typed", Codec.TEXT, Codec.INTEGER);
                    case "multiMap" -> client.multiMap("a /é");
                    case "files" -> client.files("a /é");
                    case "observe" -> client.observe();
                    case "admin" -> client.admin();
                    case "objects" -> client.objects();
                    default -> client;
                };
                String key = fields[0] + "." + fields[1];
                Method method = Objects.requireNonNull(methods.get(key), key);
                pending.remove(key);
                var events = new ArrayList<String>();
                var values = new Object[method.getParameterCount()];
                for (int i = 0; i < values.length; i++) {
                    values[i] = key.equals("cp.transact(List)")
                            ? Arrays.stream(fields[i+2].split(",")).map(ComputeWire::update).toList()
                            : argument(
                                    fields[0].startsWith("typed") && method.getParameterTypes()[i] == Object.class
                                            ? typed(fields[0], i)
                                            : method.getParameterTypes()[i],
                                    fields[i + 2],
                                    events);
                }
                Object result;
                try {
                    if (fields[0].equals("typedTopic") && values.length == 1 && values[0] instanceof List<?> texts)
                        values[0] = texts.stream().map(text -> Integer.valueOf((String) text)).toList();
                    result = method.invoke(target, values);
                    if (key.equals("counterSession.restart()")) ((CounterSession) target).get();
                    if (result instanceof java.util.concurrent.CompletableFuture<?> future) {
                        try {
                            result = future.get();
                        } catch (java.util.concurrent.ExecutionException failed) {
                            throw new InvocationTargetException(failed.getCause());
                        }
                    }
                    // Surface any close failure before Nuntius performs best-effort cleanup.
                    if (target instanceof Coordination session) session.close();
                    if (result instanceof Coordination session) session.close();
                    if (result instanceof OperatorReports || result instanceof io.fginc.legio.operations.WorkflowFiles || result instanceof Services.Counter || result instanceof LegioQueue<?>
                            || result instanceof LegioTopic<?> || result instanceof LegioRingBuffer<?> || result instanceof LegioList<?> || result instanceof LegioSet<?> || result instanceof SessionMap<?, ?> || result instanceof LegioMultiMap<?, ?>
                            || result instanceof io.fginc.legio.operations.FileAccess.Files || result instanceof Administration
                            || result instanceof LegioReference<?> || result instanceof LegioCountDownLatch || result instanceof DistributedObjects || result instanceof Compute || result instanceof Coordination || result instanceof Observation) result = "ServiceView";
                    if (result instanceof Record && !(result instanceof MapPage<?>)) result = result.toString();
                    if (result instanceof Optional<?> optional) result = optional.orElse(null);
                    if (result instanceof LegioEntries<?,?>) result = "MapView";
                    if (result instanceof Map<?,?> map) result = map.toString();
                    if (result instanceof Set<?> set) result = set.stream().map(String::valueOf).sorted().collect(Collectors.joining(","));
                    if (result instanceof MapPage<?> page) result = page.items() + "/" + page.next();
                } catch (InvocationTargetException e) {
                    Throwable cause = e.getCause();
                    if (!(cause instanceof HttpStatusException)) cause = cause.getCause();
                    if (!(cause instanceof HttpStatusException error)) throw e;
                    result = "HTTP " + error.statusCode();
                }
                String kind = switch (result) {
                    case null -> "none";
                    case Boolean b -> "bool";
                    case Number n -> "int";
                    case List<?> l -> "list";
                    case String s -> "str";
                    default -> throw new AssertionError(result);
                };
                String report = kind + ":" + result + " " + events;
                System.out.println(HexFormat.of().formatHex(report.getBytes(UTF_8)));
            }
        }
        if (!pending.isEmpty()) throw new AssertionError("Missing Python parity cases: " + pending);
        System.out.println("Covered " + methods.size() + " public Java method signatures");
    }
}

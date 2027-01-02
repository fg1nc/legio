package io.fginc.legio.nuntius;

import io.fginc.legio.api.Capabilities;
import io.fginc.legio.api.Compute;
import io.fginc.legio.api.Consistency;
import io.fginc.legio.api.DistributedObjects;
import io.fginc.legio.api.ItemEvent;
import io.fginc.legio.api.ItemListener;
import io.fginc.legio.api.Legio;
import io.fginc.legio.api.LegioCountDownLatch;
import io.fginc.legio.api.LegioEntries;
import io.fginc.legio.api.LegioException;
import io.fginc.legio.api.LegioMap;
import io.fginc.legio.api.LegioReference;
import io.fginc.legio.api.MapEvent;
import io.fginc.legio.api.MapFollower;
import io.fginc.legio.api.MapListener;
import io.fginc.legio.api.MapPage;
import io.fginc.legio.api.MapPredicate;
import io.fginc.legio.api.Registration;
import io.fginc.legio.api.StaleReplicaException;
import io.fginc.legio.api.TextEntries;
import io.fginc.legio.api.TopicListener;
import io.fginc.legio.api.TopicMessage;
import io.fginc.legio.api.UnknownOutcomeException;
import io.fginc.legio.api.UnsupportedCapabilityException;
import io.fginc.legio.api.protocol.FollowWire;
import io.fginc.legio.api.protocol.MapWire;
import io.fginc.legio.api.protocol.OrderedCalls;
import io.fginc.legio.api.protocol.ServiceWire;
import io.fginc.legio.operations.ComputeWire;
import java.io.IOException;
import java.net.URI;
import java.net.URLEncoder;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.function.Consumer;
import java.util.function.Function;

/**
 * HTTP client without discovery, listening sockets or cluster membership.
 * Portable map operations report transport failures through {@link LegioException}.
 * A rejected request retains the {@link HttpStatusException} as its cause.
 */
public final class Nuntius implements Legio, io.fginc.legio.operations.FileAccess {
    @Override
    public <T> java.util.Optional<T> service(Class<T> type) {
        if (type == io.fginc.legio.operations.FileAccess.class) return java.util.Optional.of(type.cast(this));
        if (type == io.fginc.legio.operations.BatchOperations.class
                || type == io.fginc.legio.operations.StreamingOperations.class)
            return java.util.Optional.of(type.cast(compute()));
        return java.util.Optional.empty();
    }

    @Override
    public io.fginc.legio.api.Observation observe() {
        return new RemoteServices(this);
    }

    @Override
    public io.fginc.legio.api.Administration admin() {
        return new RemoteServices(this);
    }

    private final Set<RemoteSession> sessions = java.util.concurrent.ConcurrentHashMap.newKeySet();

    @Override
    public io.fginc.legio.api.Compute compute() {
        return new RemoteCompute(this);
    }

    @Override
    public io.fginc.legio.api.Coordination openSession(Duration lease) throws IOException, InterruptedException {
        long millis = io.fginc.legio.api.Coordination.leaseMillis(lease);
        URI owner = endpoint();
        String token = io.fginc.legio.operations.ComputeWire.read(
                        portable("cp/open", ServiceWire.fields(millis), null, owner), 1)
                .get(0);
        var session =
                new RemoteSession(this, owner, java.util.UUID.fromString(token).toString());
        sessions.add(session);
        if (closed) {
            session.close();
            throw new IllegalStateException("Client closed");
        }
        return session;
    }

    /** Needs the operator token. The server refuses an invalid name at the first operation at the latest. */
    @Override
    public LegioReference<String> atomicReference(String name) {
        return new RemoteReference(this, TextEntries.mapName(name));
    }

    /** Needs the operator token. The server refuses an invalid name at the first operation at the latest. */
    @Override
    public LegioCountDownLatch countDownLatch(String name) {
        return new RemoteCountDownLatch(this, TextEntries.mapName(name));
    }

    /**
     * One operation of {@link PortableCall} or {@link RemoteObjects}, which may wait {@code wait} ms, sent once to a
     * server that offers it.
     */
    HttpResponse<String> portableOnce(String path, String body, int wait, String capability)
            throws IOException, InterruptedException {
        var response = http.send(
                portableRequest(path, body, wait, capability),
                HttpResponse.BodyHandlers.ofString(StandardCharsets.UTF_8));
        checkCapability(response, capability);
        return response;
    }

    HttpRequest portableRequest(String path, String body, int wait, String capability)
            throws IOException, InterruptedException {
        // Give the member time to report its own operation timeout by default.
        var timeout = config.timeoutOr(Duration.ofMinutes(1)).plusMillis(wait);
        return request("POST", "/portable/" + path, body, timeout, null, null, null, capability);
    }

    /** Needs the operator token. */
    @Override
    public DistributedObjects objects() {
        return new RemoteObjects(this);
    }

    void forget(RemoteSession session) {
        sessions.remove(session);
    }

    String portable(String path, String body) throws IOException, InterruptedException {
        return portable(path, body, null, endpoint());
    }

    /// An operation that a compatible server may lack.
    String portable(String path, String body, String capability) throws IOException, InterruptedException {
        return portable(path, body, null, endpoint(capability), capability, 0);
    }

    String portable(String path, String body, String ticket, URI owner) throws IOException, InterruptedException {
        return portable(path, body, ticket, owner, null, 0);
    }

    String portable(String path, String body, String ticket, URI owner, String capability, int wait)
            throws IOException, InterruptedException {
        if (closed && !path.equals("cp/close")) throw new IllegalStateException("Client closed");
        var request = HttpRequest.newBuilder(owner.resolve("/portable/" + path))
                .timeout(path.equals("cp/close") ? shortTimeout : config.longTimeout(wait))
                .POST(HttpRequest.BodyPublishers.ofString(body, StandardCharsets.US_ASCII));
        if (token != null) request.header("Authorization", "Bearer " + token);
        if (ticket != null) request.header("X-Legio-Session", ticket);
        var response = http.send(request.build(), HttpResponse.BodyHandlers.ofString(StandardCharsets.UTF_8));
        checkCapability(response, capability);
        checkStatus(response);
        return text(response);
    }

    /// Posts a body to a route that may answer after a long time, such as those of the durable batches.
    String post(String path, String type, HttpRequest.BodyPublisher body) throws IOException, InterruptedException {
        var request = HttpRequest.newBuilder(endpoint().resolve(path))
                .timeout(longTimeout)
                .header("Content-Type", type)
                .POST(body);
        if (token != null) request.header("Authorization", "Bearer " + token);
        var response = http.send(request.build(), HttpResponse.BodyHandlers.ofString(StandardCharsets.UTF_8));
        checkStatus(response);
        return text(response);
    }

    private final URI server;
    private final ServerPool pool;
    private final String token;
    private volatile boolean closed;
    private final ClientTransport http;
    private final AsyncRequests async = new AsyncRequests();
    private final Duration operationTimeout;
    private final NuntiusConfig config;
    private final Duration longTimeout;
    private final Duration shortTimeout;
    /** Why a download without a length is refused, and what to do about it. */
    private static final String MISSING_LENGTH = "Cannot verify the download: the response has no Content-Length."
            + " The server is probably older than this client: update it."
            + " Otherwise a proxy between them removes the length: let it pass Content-Length through.";

    /** Connect without credentials. */
    public static Nuntius connect(URI server) {
        return connect(server, null);
    }

    /** Authenticate with a bearer token. Use HTTPS beyond the loopback interface. */
    public static Nuntius connect(URI server, String token) {
        return new NuntiusConfig().connect(server, token);
    }

    /** Connect without credentials to one server, such as {@code "http://localhost:8080"}. */
    public static Nuntius connect(String server) {
        return connect(server, null);
    }

    /** {@link #connect(URI, String)} with the URL of one server as text, such as {@code "https://legio.example"}.
     * Refuses text without {@code http://} or {@code https://}, and lists: pass several servers as a {@code List}. */
    public static Nuntius connect(String server, String token) {
        URI uri = URI.create(server);
        if (!("http".equalsIgnoreCase(uri.getScheme()) || "https".equalsIgnoreCase(uri.getScheme()))
                || uri.getHost() == null)
            throw new IllegalArgumentException("Expected the HTTP(S) URL of one server, such as http://localhost:8080");
        return connect(uri, token);
    }

    /** Select a ready, protocol-compatible origin before each operation, even with one server.
     * Supply trusted HTTP(S) origins of one cluster. Use null for anonymous access.
     * Failover never resubmits an operation. Existing sessions stay with their owner. */
    public static Nuntius connect(List<URI> servers, String token) {
        return new NuntiusConfig().connect(servers, token);
    }

    private URI endpoint() throws InterruptedException {
        return endpoint(null);
    }

    /** With several servers, picks one that offers the capability. A single server refuses by itself. */
    private URI endpoint(String capability) throws InterruptedException {
        if (closed) throw new IllegalStateException("Client closed");
        return pool == null ? server : pool.select(http, capability);
    }

    /// Asks a server, without the token, on each call: keep the answer if you need it often. Empty for a
    /// server older than the capabilities.
    @Override
    public Set<String> capabilities() {
        try {
            var response =
                    http.send(ServerPool.probe(endpoint(), shortTimeout), HttpResponse.BodyHandlers.discarding());
            int status = response.statusCode();
            // A server that is joining or in maintenance answers 503, with its capabilities.
            if (status != 200 && status != 503) throw new HttpStatusException(status, "Readiness check failed");
            return ServiceWire.capabilities(response.headers().allValues(ServiceWire.CAPABILITIES_HEADER));
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            throw new LegioException("Interrupted", interrupted);
        } catch (IOException unavailable) {
            throw new LegioException("Cannot read the capabilities of the server", unavailable);
        }
    }

    Nuntius(URI server, String token, ServerPool pool, NuntiusConfig config) {
        this.operationTimeout = config.timeoutOr(Duration.ofSeconds(30));
        this.config = config;
        this.longTimeout = config.longTimeout(0);
        this.shortTimeout = config.atMost(Duration.ofSeconds(5));
        this.http = new ClientTransport(config.httpClient());
        this.pool = pool;
        this.server = server;
        this.token = token;
    }

    private final Set<RemoteFeed> feeds = java.util.concurrent.ConcurrentHashMap.newKeySet();

    private Feed feed(String path, long cursor) throws IOException, InterruptedException {
        if (cursor < -1) throw new IllegalArgumentException("Invalid cursor");
        var request = HttpRequest.newBuilder(endpoint().resolve(path))
                .timeout(operationTimeout)
                .header("Accept", "text/event-stream");
        if (token != null) request.header("Authorization", "Bearer " + token);
        if (cursor >= 0) request.header("Last-Event-ID", Long.toString(cursor));
        var feed = new RemoteFeed(http, request, feeds);
        feeds.add(feed);
        if (closed) {
            feeds.remove(feed);
            throw new IllegalStateException("Client is closed");
        }
        return feed.start();
    }

    public Feed watch(String name, String key) throws IOException, InterruptedException {
        return feed(
                "/events/maps/" + segment(TextEntries.mapName(name)) + "?format=fields"
                        + (key == null ? "" : "&key=" + segment(TextEntries.key(key))),
                -1);
    }

    private final Set<RemoteListener> listeners = java.util.concurrent.ConcurrentHashMap.newKeySet();

    private Registration listen(
            String path, String filter, String capability, MapListener<String, String> listener, boolean includeValue) {
        java.util.Objects.requireNonNull(listener, "listener");
        try {
            return open(
                    path + "?format=fields&values=" + includeValue + filter,
                    -1,
                    capability,
                    event -> tell(listener, event),
                    listener::onEnd);
        } catch (IOException | InterruptedException failure) {
            throw refusal(failure, capability);
        }
    }

    private Registration follow(String map, MapPredicate predicate, MapFollower<String, String> follower) {
        java.util.Objects.requireNonNull(follower, "follower");
        String path = "/events/follow/" + segment(map) + "?format=fields&where=" + segment(predicate.where());
        try {
            // a stream opened again gives everything again
            return open(
                    path,
                    -1,
                    Capabilities.MAP_FOLLOW,
                    line -> FollowWire.read(line, follower),
                    () -> follower.onStale(-1),
                    follower::onEnd);
        } catch (IOException | InterruptedException failure) {
            throw refusal(failure, Capabilities.MAP_FOLLOW);
        }
    }

    /** What the caller of a map gets when its stream cannot be opened. */
    private static RuntimeException refusal(Exception failure, String capability) {
        if (failure instanceof HttpStatusException refused) {
            checkCapability(refused, capability);
            if (refused.statusCode() == 400) return new IllegalArgumentException("Invalid key or predicate", refused);
        }
        if (failure instanceof InterruptedException) {
            Thread.currentThread().interrupt();
            return new LegioException("Interrupted", failure);
        }
        return new LegioException(failure.getMessage(), failure);
    }

    private static void tell(MapListener<String, String> listener, Event event) {
        switch (event.kind()) {
            case ADDED, UPDATED, REMOVED, EXPIRED, EVICTED ->
                listener.onEvent(new MapEvent<>(
                        MapEvent.Type.valueOf(event.kind().name()), event.key(), event.oldValue(), event.value()));
            default -> listener.onLost(event.partition(), event.count());
        }
    }

    /** The elements that enter and leave the queue or the set of {@code path}. */
    private Registration listenItems(
            String path, String capability, ItemListener<String> listener, boolean includeValue)
            throws IOException, InterruptedException {
        java.util.Objects.requireNonNull(listener, "listener");
        try {
            return open(
                    path + "?format=fields&values=" + includeValue,
                    -1,
                    capability,
                    event -> {
                        switch (event.kind()) {
                            case ADDED -> listener.onEvent(new ItemEvent<>(ItemEvent.Type.ADDED, event.value()));
                            case REMOVED -> listener.onEvent(new ItemEvent<>(ItemEvent.Type.REMOVED, event.oldValue()));
                            default -> listener.onLost(event.count());
                        }
                    },
                    listener::onEnd);
        } catch (HttpStatusException refused) {
            checkCapability(refused, capability);
            throw refused;
        }
    }

    /** The messages of the topic of {@code path} from sequence {@code next} on, -1 for the oldest retained one. */
    private Registration listenMessages(String path, long next, TopicListener<String> listener)
            throws IOException, InterruptedException {
        java.util.Objects.requireNonNull(listener, "listener");
        if (next < -1) throw new IllegalArgumentException("Invalid cursor");
        try {
            return open(
                    path,
                    next,
                    null,
                    event -> {
                        if (event.kind() == Kind.MESSAGE)
                            listener.onMessage(new TopicMessage<>(event.cursor() - 1, event.value()));
                        else listener.onLost(event.cursor(), event.count());
                    },
                    listener::onEnd);
        } catch (HttpStatusException refused) {
            if (refused.statusCode() == 400) throw new IllegalArgumentException("Invalid cursor or capacity", refused);
            throw refused;
        }
    }

    /** A server counts a stream just closed until it writes to it again: waits for its place. */
    private static final Duration STREAM_PATIENCE = Duration.ofSeconds(6);

    /**
     * @param next       where the stream starts, -1 to leave it to the server
     * @param capability {@code null} when every server has the stream
     */
    private Registration open(
            String path, long next, String capability, Consumer<Event> receiver, Consumer<LegioException> onEnd)
            throws IOException, InterruptedException {
        return open(
                path,
                next,
                capability,
                line -> {
                    Event event = ServiceWire.event(line);
                    return () -> receiver.accept(event);
                },
                () -> {},
                onEnd);
    }

    /** As the other {@code open}, for lines that are not events; see {@link RemoteListener}. */
    private Registration open(
            String path,
            long next,
            String capability,
            Function<String, Runnable> calls,
            Runnable broken,
            Consumer<LegioException> onEnd)
            throws IOException, InterruptedException {
        long deadline = System.nanoTime() + STREAM_PATIENCE.toNanos();
        while (true) {
            if (closed) throw new IllegalStateException("Client is closed");
            var remote = new RemoteListener(
                    http, new ListenerRequests(path, next, capability), calls, broken, onEnd, listeners);
            try {
                remote.start();
                if (!closed) return remote;
                remote.close();
                throw new IllegalStateException("Client is closed");
            } catch (HttpStatusException refused) {
                if (refused.statusCode() != 429 || System.nanoTime() - deadline > 0) throw refused;
            }
            Thread.sleep(250);
        }
    }

    /** Each connection of a listener goes to a ready server that offers {@code capability}, the same or another. */
    private final class ListenerRequests implements EventStream.Requests {
        private final String path;
        private final long next;
        private final String capability;
        private boolean first = true;

        ListenerRequests(String path, long next, String capability) {
            this.path = path;
            this.next = next;
            this.capability = capability;
        }

        @Override
        public HttpRequest.Builder next() throws IOException, InterruptedException {
            URI target;
            try {
                target = endpoint(capability);
            } catch (LegioException unavailable) {
                boolean denied = unavailable.getCause() instanceof HttpStatusException status
                        && (status.statusCode() == 401 || status.statusCode() == 403);
                if (first || denied) throw unavailable;
                throw new IOException(unavailable); // none is ready for now: ask again later
            }
            first = false;
            var request = HttpRequest.newBuilder(target.resolve(path))
                    .timeout(operationTimeout)
                    .header("Accept", "text/event-stream");
            if (token != null) request.header("Authorization", "Bearer " + token);
            if (next >= 0) request.header("Last-Event-ID", Long.toString(next));
            return request;
        }
    }

    String structure(String path, String body, int wait) throws IOException, InterruptedException {
        return structure(path, body, wait, null);
    }

    String structure(String path, String body, int wait, String capability) throws IOException, InterruptedException {
        if (closed) throw new IllegalStateException("Client is closed");
        var timeout = operationTimeout.plusMillis(wait);
        var response =
                send(body == null ? "GET" : "POST", "/structures/" + path, body, timeout, null, null, null, capability);
        checkCapability(response, capability);
        checkStatus(response);
        if (response.statusCode() == 204) return null;
        return text(response);
    }

    static String base(String type, String name) {
        return type + "/" + segment(TextEntries.mapName(name)) + "/";
    }

    private static String capacity(int bound) {
        if (bound < 1) throw new IllegalArgumentException("Expected a positive capacity");
        return "?capacity=" + bound;
    }

    private static boolean flag(String value) throws IOException {
        if ("true".equals(value)) return true;
        if ("false".equals(value)) return false;
        throw new IOException("Expected a boolean");
    }

    public Counter counter(String name) {
        return new RemoteCounter(this, name, base("counter", name));
    }

    /**
     * Asks one ready server after another, until one holds everything the session has seen. The others refuse
     * before they change anything, so an addition runs at most once: any other failure ends the search.
     */
    String counterSession(String counter, String path, String observation) throws IOException, InterruptedException {
        if (closed) throw new IllegalStateException("Client is closed");
        var behind = new java.util.HashSet<URI>();
        HttpStatusException refusal = null;
        while (pool != null || behind.isEmpty()) {
            URI owner = pool == null ? endpoint() : pool.select(http, Capabilities.COUNTER_SESSION, behind);
            if (owner == null) break;
            var request = HttpRequest.newBuilder(owner.resolve("/structures/" + path))
                    .timeout(operationTimeout)
                    .POST(HttpRequest.BodyPublishers.ofString(observation));
            if (token != null) request.header("Authorization", "Bearer " + token);
            var response = http.send(request.build(), HttpResponse.BodyHandlers.ofString(StandardCharsets.UTF_8));
            if (response.statusCode() != 412) {
                checkCapability(response, Capabilities.COUNTER_SESSION);
                checkStatus(response);
                return text(response);
            }
            refusal = new HttpStatusException(412, response.body());
            behind.add(owner);
        }
        throw new StaleReplicaException(counter, refusal);
    }

    public StringSet crdtSet(String name) {
        String base = base("set", name);
        return new StringSet() {
            public boolean add(String value) throws IOException, InterruptedException {
                return flag(structure(base + "add", TextEntries.value(value), 0));
            }

            public boolean remove(String value) throws IOException, InterruptedException {
                return flag(structure(base + "remove", TextEntries.value(value), 0));
            }

            @Override
            public boolean contains(String value) throws IOException, InterruptedException {
                return flag(structure(base + "contains", TextEntries.value(value), 0, Capabilities.SET_CONTAINS));
            }

            @Override
            public int size() throws IOException, InterruptedException {
                return Integer.parseInt(structure(base + "size", null, 0, Capabilities.SET_SIZE));
            }

            public List<String> values() throws IOException, InterruptedException {
                return ServiceWire.parse(structure(base + "list?format=fields", null, 0));
            }

            @Override
            public Registration addItemListener(ItemListener<String> listener, boolean includeValue)
                    throws IOException, InterruptedException {
                return listenItems(
                        "/events/sets/" + segment(name), Capabilities.SET_ITEM_LISTENER, listener, includeValue);
            }
        };
    }

    public Queue queue(String name, int capacity) {
        String base = base("queue", name), options = capacity(capacity);
        return new Queue() {
            public boolean offer(String value) throws IOException, InterruptedException {
                return flag(structure(base + "offer" + options, TextEntries.value(value), 0));
            }

            @Override
            public boolean offer(String value, Duration timeout) throws IOException, InterruptedException {
                TextEntries.value(value);
                int wait = io.fginc.legio.api.Services.waitMillis(timeout);
                if (Thread.interrupted()) throw new InterruptedException();
                String path = base + "offerWait" + options + "&timeoutMillis=" + wait;
                return flag(structure(path, value, wait, Capabilities.QUEUE_OFFER_WAIT));
            }

            public String peek() throws IOException, InterruptedException {
                return structure(base + "peek" + options, null, 0);
            }

            public String poll(Duration timeout) throws IOException, InterruptedException {
                int wait = io.fginc.legio.api.Services.waitMillis(timeout);
                if (Thread.interrupted()) throw new InterruptedException();
                return structure(base + "poll" + options + "&waitMillis=" + wait, "", wait);
            }

            public int size() throws IOException, InterruptedException {
                return Integer.parseInt(structure(base + "size" + options, null, 0));
            }

            @Override
            public Registration addItemListener(ItemListener<String> listener, boolean includeValue)
                    throws IOException, InterruptedException {
                return listenItems(
                        "/events/queues/" + segment(name), Capabilities.QUEUE_ITEM_LISTENER, listener, includeValue);
            }
        };
    }

    public Topic topic(String name, int capacity) {
        String base = base("topic", name), options = capacity(capacity);
        String events = "/events/topics/" + segment(name) + "?format=fields&capacity=" + capacity;
        var publications = new OrderedCalls(
                task -> ClientTransport.thread(task).start(), task -> CompletableFuture.runAsync(task));
        return new Topic() {
            public long publish(String value) throws IOException, InterruptedException {
                return Long.parseLong(structure(base + "publish" + options, TextEntries.value(value), 0));
            }

            public Feed subscribe(long cursor) throws IOException, InterruptedException {
                return feed(events, cursor);
            }

            @Override
            public long publishAll(List<? extends String> values) throws IOException, InterruptedException {
                return send(encoded(values));
            }

            @Override
            public CompletableFuture<Long> publishAsync(String value) {
                TextEntries.value(value);
                return publications.submit(1, () -> publish(value));
            }

            @Override
            public CompletableFuture<Long> publishAllAsync(List<? extends String> values) {
                String body = encoded(values);
                return publications.submit(Math.max(1, values.size()), () -> send(body));
            }

            @Override
            public Registration addMessageListener(long next, TopicListener<String> listener)
                    throws IOException, InterruptedException {
                return listenMessages(events, next, listener);
            }

            private long send(String body) throws IOException, InterruptedException {
                return Long.parseLong(
                        structure(base + "publishAll" + options, body, 0, Capabilities.TOPIC_PUBLISH_ALL));
            }

            private static String encoded(List<? extends String> values) {
                TextEntries.batchSize(values.size());
                values.forEach(TextEntries::value);
                return ServiceWire.fields(values.toArray());
            }
        };
    }

    /** Its operations need the capability {@link io.fginc.legio.api.Capabilities#MULTIMAP}. */
    @Override
    public io.fginc.legio.api.LegioMultiMap<String, String> multiMap(String name) {
        return new RemoteMultiMap(this, TextEntries.mapName(name));
    }

    /** Its operations need the capability {@link Capabilities#RINGBUFFER}. */
    @Override
    public io.fginc.legio.api.LegioRingBuffer<String> ringBuffer(String name, int capacity) {
        return new RemoteRingBuffer(this, name, capacity);
    }

    /** Its operations need the capability {@link Capabilities#LIST}. */
    @Override
    public io.fginc.legio.api.LegioList<String> list(String name) {
        return new RemoteList(this, TextEntries.mapName(name));
    }

    public String nextId() throws IOException, InterruptedException {
        return structure("id", null, 0);
    }

    /** Detailed operator documents, separate from the application API. */
    public io.fginc.legio.operations.OperatorReports reports() {
        return new RemoteReports(this);
    }

    /** Workflows described in YAML files, for the operator or a client with the {@code workflow} right. */
    public io.fginc.legio.operations.WorkflowFiles workflows() {
        return new RemoteWorkflows(this);
    }

    /// Readable user maps for command completion. A server without the names format returns the web
    /// console's JSON document, which gives no candidates. Waits up to two seconds by default.
    ///
    /// @return map names visible through the server
    /// @throws IOException if the request fails or the response cannot be read
    /// @throws InterruptedException if interrupted while waiting for the response
    List<String> mapNames() throws IOException, InterruptedException {
        var response = send("GET", "/api/maps?format=names", null, config.timeoutOr(Duration.ofSeconds(2)));
        if (response.statusCode() == 404) return List.of();
        checkStatus(response);
        String type = response.headers().firstValue("Content-Type").orElse("");
        if (!type.split(";", 2)[0].strip().equalsIgnoreCase("text/plain")) return List.of();
        return response.body()
                .lines()
                .filter(name -> !name.isBlank() && name.codePoints().noneMatch(Character::isISOControl))
                .toList();
    }

    @Override
    public LegioMap<String, String> map(String name) {
        return map(name, null);
    }

    /** Null consistency selects the server default. */
    @Override
    public LegioMap<String, String> map(String name, Consistency level) {
        return new PartitionedMap(TextEntries.mapName(name), level == null ? null : level.name());
    }

    /** Local copy on the contacted server. Writes propagate asynchronously. */
    @Override
    public LegioEntries<String, String> replicatedMap(String name) {
        return new MapView(TextEntries.mapName(name), true, null);
    }

    /** Partitioned maps add TTL, conditional writes, batches and cursor pages. */
    private final class PartitionedMap extends MapView implements LegioMap<String, String> {
        private PartitionedMap(String name, String consistency) {
            super(name, false, consistency);
        }

        public boolean putIfAbsent(String key, String value) {
            return super.flag("PUT", "putIfAbsent", key, TextEntries.value(value));
        }

        public boolean putIfAbsent(String key, String value, Duration ttl) {
            return super.flag(
                    "putIfAbsentTtl",
                    key,
                    TextEntries.value(value),
                    TextEntries.ttlMillis(ttl),
                    null,
                    Capabilities.MAP_PUT_IF_ABSENT_TTL);
        }

        public String put(String key, String value, Duration ttl, Duration maxIdle) {
            return super.operation(
                    "PUT",
                    PUT_MAX_IDLE + segment(TextEntries.key(key)),
                    TextEntries.value(value),
                    true,
                    false,
                    TextEntries.ttlMillis(ttl),
                    TextEntries.idleMillis(maxIdle),
                    Capabilities.MAP_MAX_IDLE);
        }

        public boolean putIfAbsent(String key, String value, Duration ttl, Duration maxIdle) {
            return super.flag(
                    "putIfAbsentMaxIdle",
                    key,
                    TextEntries.value(value),
                    TextEntries.ttlMillis(ttl),
                    TextEntries.idleMillis(maxIdle),
                    Capabilities.MAP_MAX_IDLE);
        }

        public boolean setTtl(String key, Duration ttl) {
            return super.flag("setTtl", key, null, TextEntries.ttlMillis(ttl), null, Capabilities.MAP_SET_TTL);
        }

        public boolean evict(String key) {
            String path = "evict/" + segment(TextEntries.key(key));
            return super.flag(
                    "evict",
                    "evict",
                    super.operation("DELETE", path, null, true, false, null, null, Capabilities.MAP_EVICT));
        }

        public void evictAll() {
            super.wholeMap("DELETE", "evictAll", Capabilities.MAP_EVICT, "evictAll");
        }

        public void putTransient(String key, String value) {
            putTransient(key, value, (Long) null);
        }

        public void putTransient(String key, String value, Duration ttl) {
            putTransient(key, value, (Long) TextEntries.ttlMillis(ttl));
        }

        private void putTransient(String key, String value, Long ttlMillis) {
            String path = "putTransient/" + segment(TextEntries.key(key));
            super.operation(
                    "PUT",
                    path,
                    TextEntries.value(value),
                    true,
                    false,
                    ttlMillis,
                    null,
                    Capabilities.MAP_PUT_TRANSIENT);
        }

        /** What a refused flush did not store stays queued: asking again is safe, so no outcome is unknown. */
        public void flush() {
            super.wholeMap("POST", "flush", Capabilities.MAP_FLUSH, "GET");
        }

        public int loadAll(Set<String> keys, boolean replaceExisting) {
            String path = "loadKeys?replace=" + replaceExisting;
            String held = super.operation(
                    "POST", path, MapWire.keys(keys), false, false, null, null, Capabilities.MAP_LOAD_KEYS);
            try {
                return Integer.parseInt(held);
            } catch (NumberFormatException error) {
                throw super.failure("loadAll", error);
            }
        }

        public boolean replace(String key, String value) {
            return super.flag("PUT", "replace", key, TextEntries.value(value));
        }

        public boolean replace(String key, String expected, String value) {
            return super.flag("PUT", "replaceIf", key, MapWire.comparison(expected, value));
        }

        public boolean remove(String key, String expected) {
            return super.flag("PUT", "removeIf", key, TextEntries.value(expected));
        }

        public Map<String, String> getAll(Set<String> keys) {
            return batch("getAll", keys);
        }

        public Map<String, String> removeAll(Set<String> keys) {
            return batch("removeAll", keys);
        }

        private Map<String, String> batch(String action, Set<String> keys) {
            String result = super.operation("POST", action, MapWire.keys(keys), true, action.equals("getAll"));
            try {
                var entries = MapWire.decode(result);
                if (!keys.containsAll(entries.keySet())) throw new IllegalArgumentException("Unrequested key");
                return entries;
            } catch (IllegalArgumentException error) {
                throw super.failure(action.equals("getAll") ? "GET" : action, error);
            }
        }

        public void putAll(Map<String, String> entries) {
            written(super.operation("POST", "putAll", MapWire.encode(entries), true, false));
        }

        private Void written(String reply) {
            if (!reply.isEmpty()) throw super.failure("putAll", new IOException("Unexpected batch reply"));
            return null;
        }

        @Override
        public CompletableFuture<String> getAsync(String key) {
            return super.entryAsync("GET", key, null, value -> value);
        }

        @Override
        public CompletableFuture<String> putAsync(String key, String value) {
            return super.entryAsync("PUT", key, TextEntries.value(value), previous -> previous);
        }

        @Override
        public CompletableFuture<Void> setAsync(String key, String value) {
            return super.entryAsync("PUT", key, TextEntries.value(value), previous -> null);
        }

        @Override
        public CompletableFuture<String> removeAsync(String key) {
            return super.entryAsync("DELETE", key, null, previous -> previous);
        }

        @Override
        public CompletableFuture<Boolean> deleteAsync(String key) {
            return super.entryAsync("DELETE", key, null, previous -> previous != null);
        }

        @Override
        public CompletableFuture<Void> putAllAsync(Map<String, String> entries) {
            return super.postAsync("putAll", MapWire.encode(entries), this::written);
        }

        public MapPage<Map.Entry<String, String>> page(String cursor, int limit) {
            TextEntries.pageSize(limit);
            if ("".equals(cursor)) throw new IllegalArgumentException("Invalid cursor");
            String body = super.operation("POST", "page?limit=" + limit, cursor == null ? "" : cursor, false, true);
            return MapWire.page(body, limit);
        }

        @Override
        public long removeAll(MapPredicate predicate) {
            return matching("removeAllWhere", predicate.where(), Capabilities.MAP_REMOVE_ALL_PREDICATE);
        }

        @Override
        public long executeOnEntries(Compute.Processor processor, MapPredicate predicate) {
            if (processor.value() != null) TextEntries.value(processor.value());
            String body = ServiceWire.fields(predicate.where(), ComputeWire.encode(processor));
            return matching("executeOnEntries", body, Capabilities.MAP_EXECUTE_ON_ENTRIES);
        }

        /** Runs as long as the map needs: only the connection, never a delay, ends it early. */
        private long matching(String action, String body, String capability) {
            try {
                return Long.parseLong(
                        super.operation("POST", action, body, true, false, null, null, capability, longTimeout));
            } catch (NumberFormatException error) {
                throw super.failure("POST", error);
            } catch (LegioException refused) {
                if (!(refused.getCause() instanceof HttpStatusException status) || status.statusCode() != 400)
                    throw refused;
                // an older server refuses the consistency header before it looks at the operation
                if (pool == null && !capabilities().contains(capability))
                    throw new UnsupportedCapabilityException(capability, status);
                throw new IllegalArgumentException("Invalid predicate or processor", status);
            }
        }

        @Override
        public String put(String key, String value, Duration ttl) {
            return super.entry("PUT", key, TextEntries.value(value), TextEntries.ttlMillis(ttl));
        }

        @Override
        public Registration follow(MapPredicate predicate, MapFollower<String, String> follower) {
            return Nuntius.this.follow(name(), predicate, follower);
        }
    }

    /** The only map operation that answers 201: there was no previous value, not an empty one. */
    private static final String PUT_MAX_IDLE = "putMaxIdle/";

    /** The body of a 503 that wrote nothing. After any other 5xx, a write may have been applied. */
    private static final String NOT_WRITTEN = "{\"error\":\"unavailable\"}";

    /** Operations common to partitioned and replicated maps. */
    private class MapView implements LegioEntries<String, String> {
        private final String name;
        private final String base;
        private final String entries;
        private final String consistency;
        private final boolean replicated;

        private MapView(String name, boolean replicated, String consistency) {
            this.name = name;
            this.replicated = replicated;
            this.consistency = consistency;
            this.base = (replicated ? "/replicated/" : "/map-ops/") + segment(name);
            this.entries = replicated ? base + "/entries/" : "/v1/maps/" + v1Segment(name) + "/entries/";
        }

        public String name() {
            return name;
        }

        public String get(String key) {
            return entry("GET", key, null, null);
        }

        public String put(String key, String value) {
            return entry("PUT", key, TextEntries.value(value), null);
        }

        public String remove(String key) {
            return entry("DELETE", key, null, null);
        }

        public boolean containsKey(String key) {
            return flag("GET", "contains", key, null);
        }

        @Override
        public Registration addEntryListener(MapListener<String, String> listener, boolean includeValue) {
            return listen("", listener, includeValue);
        }

        @Override
        public Registration addEntryListener(String key, MapListener<String, String> listener, boolean includeValue) {
            return listen("&key=" + segment(TextEntries.key(key)), listener, includeValue);
        }

        @Override
        public Registration addEntryListener(
                MapPredicate predicate, MapListener<String, String> listener, boolean includeValue) {
            return listen("&where=" + segment(predicate.where()), listener, includeValue);
        }

        private Registration listen(String filter, MapListener<String, String> listener, boolean includeValue) {
            String kind = replicated ? "replicated/" : "entries/";
            String capability = replicated ? Capabilities.REPLICATED_ENTRY_LISTENER : Capabilities.MAP_ENTRY_LISTENER;
            return Nuntius.this.listen("/events/" + kind + segment(name), filter, capability, listener, includeValue);
        }

        private String entry(String method, String key, String body, Long ttlMillis) {
            if (closed) throw new IllegalStateException("Client is closed");
            String path = entryPath(key);
            try {
                return entry(method, send(method, path, body, operationTimeout, consistency, ttlMillis));
            } catch (IOException | InterruptedException error) {
                throw failure(method, error);
            }
        }

        private String entryPath(String key) {
            TextEntries.key(key);
            return entries + (replicated ? segment(key) : v1Segment(key));
        }

        private String entry(String method, HttpResponse<String> response) throws IOException {
            int status = response.statusCode();
            String raw = response.body();
            if (status == 409) {
                var mismatch = new ClassCastException("Not a string in " + name);
                mismatch.initCause(new HttpStatusException(status, raw));
                throw mismatch;
            }
            if (status == 204) throw new IOException("Incompatible map protocol: expected 200 or 201");
            if (status == 503 && raw.strip().equals("{\"error\":\"unknown_outcome\"}"))
                throw new UnknownOutcomeException(name, method, new HttpStatusException(status, raw));
            boolean missing = status == 404
                    && !method.equals("PUT")
                    && (replicated || raw.strip().equals("{\"error\":\"not_found\"}"));
            if (!missing && status != 200 && !(status == 201 && method.equals("PUT")))
                throw new HttpStatusException(status, raw);
            if (consistency != null
                    && !response.headers()
                            .firstValue("X-Legio-Consistency")
                            .orElse("")
                            .equals(consistency)) throw new IOException("Consistency not confirmed");
            if (missing || status == 201) return null;
            return replicated ? text(response) : raw;
        }

        private <T> CompletableFuture<T> entryAsync(String method, String key, String body, Function<String, T> read) {
            return sendAsync(method, entryPath(key), body, response -> read.apply(entry(method, response)));
        }

        private <T> CompletableFuture<T> postAsync(String action, String body, Function<String, T> read) {
            return sendAsync(
                    "POST",
                    base + "/" + action,
                    body,
                    response -> read.apply(answer(response, action, consistency, null)));
        }

        /** The same request, answer and failures as the synchronous operations, without waiting. */
        private <T> CompletableFuture<T> sendAsync(String method, String path, String body, Reader<T> reader) {
            return async.submit(() -> {
                if (closed) throw new IllegalStateException("Client is closed");
                return target().thenCompose(server -> http.sendAsync(
                                request(server, method, path, body, operationTimeout, consistency, null, null),
                                HttpResponse.BodyHandlers.ofString(StandardCharsets.UTF_8)))
                        .handle((response, error) -> {
                            try {
                                if (error == null) return reader.read(response);
                            } catch (IOException unexpected) {
                                throw failure(method, unexpected);
                            }
                            if (AsyncRequests.cause(error) instanceof IOException lost) throw failure(method, lost);
                            throw new CompletionException(AsyncRequests.cause(error));
                        });
            });
        }

        private LegioException failure(String method, Exception error) {
            if (error instanceof InterruptedException) Thread.currentThread().interrupt();
            boolean certain = error instanceof HttpStatusException status
                    && (status.statusCode() < 500
                            || status.statusCode() == 503
                                    && NOT_WRITTEN.equals(status.body().strip()));
            if (!method.equals("GET") && !certain) return new UnknownOutcomeException(name, method, error);
            return new LegioException(error.getMessage(), error);
        }

        private String operation(String method, String path, String body, boolean scoped, boolean read) {
            return operation(method, path, body, scoped, read, null, null, null);
        }

        private String operation(
                String method,
                String path,
                String body,
                boolean scoped,
                boolean read,
                Long ttlMillis,
                Long idleMillis,
                String capability) {
            return operation(method, path, body, scoped, read, ttlMillis, idleMillis, capability, operationTimeout);
        }

        private String operation(
                String method,
                String path,
                String body,
                boolean scoped,
                boolean read,
                Long ttlMillis,
                Long idleMillis,
                String capability,
                Duration timeout) {
            if (closed) throw new IllegalStateException("Client is closed");
            String level = scoped ? consistency : null;
            try {
                var response = send(method, base + "/" + path, body, timeout, level, ttlMillis, idleMillis, capability);
                return answer(response, path, level, capability);
            } catch (IOException | InterruptedException error) {
                throw failure(read ? "GET" : method, error);
            }
        }

        /** An operation on every entry: it lasts as long as the map or its store takes. */
        private void wholeMap(String method, String action, String capability, String reported) {
            if (closed) throw new IllegalStateException("Client is closed");
            try {
                var response = send(method, base + "/" + action, null, longTimeout, null, null, null, capability);
                checkCapability(response, capability);
                checkStatus(response);
            } catch (IOException | InterruptedException error) {
                throw failure(reported, error);
            }
        }

        private String answer(HttpResponse<String> response, String path, String level, String capability)
                throws IOException {
            checkCapability(response, capability);
            if (response.statusCode() == 409) {
                var mismatch = new ClassCastException("Not a string in " + name);
                mismatch.initCause(new HttpStatusException(409, response.body()));
                throw mismatch;
            }
            if (response.statusCode() == 400 && path.startsWith("page?"))
                throw new IllegalArgumentException("Invalid cursor", new HttpStatusException(400, response.body()));
            checkStatus(response);
            boolean absent = response.statusCode() == 201 && path.startsWith(PUT_MAX_IDLE);
            if (response.statusCode() != 200 && !absent) throw new IOException("Unexpected map response");
            if (level != null
                    && !level.equals(
                            response.headers().firstValue("X-Legio-Consistency").orElse(null)))
                throw new IOException("Consistency not confirmed");
            return absent ? null : text(response);
        }

        private boolean flag(String method, String action, String key, String body) {
            String path = action + "/" + segment(TextEntries.key(key));
            return flag(method, action, operation(method, path, body, true, method.equals("GET")));
        }

        private boolean flag(
                String action, String key, String body, long ttlMillis, Long idleMillis, String capability) {
            String path = action + "/" + segment(TextEntries.key(key));
            return flag("PUT", action, operation("PUT", path, body, true, false, ttlMillis, idleMillis, capability));
        }

        private boolean flag(String method, String action, String answer) {
            return switch (answer) {
                case "true" -> true;
                case "false" -> false;
                default -> throw failure(method, new IOException("Expected a boolean for " + action));
            };
        }

        public int size() {
            return Integer.parseInt(operation("GET", "size", null, false, true));
        }

        public void clear() {
            operation("DELETE", "clear", null, false, false);
        }
    }

    private static String v1Segment(String text) {
        return segment(text).replace("*", "%2A").replace("%7E", "~");
    }

    static String segment(String text) {
        if (text.isEmpty()) throw new IllegalArgumentException("Empty path segment");
        return URLEncoder.encode(text, StandardCharsets.UTF_8).replace("+", "%20");
    }

    String persistentOperation(String path) throws IOException, InterruptedException {
        var response = send("POST", path, null, longTimeout);
        checkStatus(response);
        return text(response);
    }

    String required(String method, String path, String body, String consistency)
            throws IOException, InterruptedException {
        var response = send(method, path, body, operationTimeout, consistency);
        checkStatus(response);
        return text(response);
    }

    static String text(HttpResponse<String> response) {
        // HttpApi adds exactly one LF to nonempty responses, even when the value ends in LF.
        String text = response.body();
        return text.endsWith("\n") ? text.substring(0, text.length() - 1) : text;
    }

    private HttpResponse<String> send(String method, String path, String body, Duration timeout)
            throws IOException, InterruptedException {
        return send(method, path, body, timeout, null);
    }

    private HttpResponse<String> send(String method, String path, String body, Duration timeout, String consistency)
            throws IOException, InterruptedException {
        return send(method, path, body, timeout, consistency, null);
    }

    private HttpResponse<String> send(
            String method, String path, String body, Duration timeout, String consistency, Long ttlMillis)
            throws IOException, InterruptedException {
        return send(method, path, body, timeout, consistency, ttlMillis, null, null);
    }

    private HttpResponse<String> send(
            String method,
            String path,
            String body,
            Duration timeout,
            String consistency,
            Long ttlMillis,
            Long idleMillis,
            String capability)
            throws IOException, InterruptedException {
        var request = request(method, path, body, timeout, consistency, ttlMillis, idleMillis, capability);
        return http.send(request, HttpResponse.BodyHandlers.ofString(StandardCharsets.UTF_8));
    }

    private HttpRequest request(
            String method,
            String path,
            String body,
            Duration timeout,
            String consistency,
            Long ttlMillis,
            Long idleMillis,
            String capability)
            throws IOException, InterruptedException {
        return request(endpoint(capability), method, path, body, timeout, consistency, ttlMillis, idleMillis);
    }

    /** {@link #endpoint()} without waiting. */
    private CompletableFuture<URI> target() {
        return pool == null ? CompletableFuture.completedFuture(server) : pool.selectAsync(http, null);
    }

    private interface Reader<T> {
        T read(HttpResponse<String> response) throws IOException;
    }

    private HttpRequest request(
            URI target,
            String method,
            String path,
            String body,
            Duration timeout,
            String consistency,
            Long ttlMillis,
            Long idleMillis) {
        var request = HttpRequest.newBuilder(target.resolve(path))
                .timeout(timeout)
                .method(
                        method,
                        body == null ? HttpRequest.BodyPublishers.noBody() : HttpRequest.BodyPublishers.ofString(body));
        if (ttlMillis != null) request.header("X-Legio-Ttl-Millis", ttlMillis.toString());
        if (idleMillis != null) request.header("X-Legio-Max-Idle-Millis", idleMillis.toString());
        if (consistency != null) request.header("X-Legio-Consistency", consistency);
        if (token != null) request.header("Authorization", "Bearer " + token);
        return request.build();
    }

    private static void checkStatus(HttpResponse<String> response) throws HttpStatusException {
        if (response.statusCode() / 100 != 2) throw new HttpStatusException(response.statusCode(), response.body());
    }

    /** An optional operation has a route of its own: a server that ignores it has done nothing. */
    private static void checkCapability(HttpResponse<String> response, String capability) {
        if (capability != null && response.statusCode() / 100 != 2)
            checkCapability(new HttpStatusException(response.statusCode(), response.body()), capability);
    }

    private static void checkCapability(HttpStatusException refused, String capability) {
        if (refused.statusCode() == 404 || refused.statusCode() == 405)
            throw new UnsupportedCapabilityException(capability, refused);
    }

    @Override
    public void close() {
        closed = true;
        feeds.forEach(RemoteFeed::close);
        listeners.forEach(RemoteListener::close);
        for (var session : List.copyOf(sessions)) {
            try {
                session.close();
            } catch (IOException failure) {
                /* the independent member lease expires */
            }
        }
        // A graceful close would wait forever for an open event stream.
        http.close();
    }

    static String option(String key, String value) {
        return value == null ? "" : "&" + key + "=" + segment(value);
    }

    public List<String> fileTrees() throws IOException, InterruptedException {
        return ServiceWire.parse(required("GET", "/file-ops/trees?format=fields", null, null));
    }

    public Files files(String tree) {
        String root = "?tree=" + segment(TextEntries.mapName(tree)) + "&format=fields";
        return new Files() {
            private String run(String method, String action, String path, String target)
                    throws IOException, InterruptedException {
                return required(
                        method,
                        "/file-ops/" + action + root + (path.isEmpty() ? "" : option("path", path))
                                + option("target", target),
                        null,
                        null);
            }

            public List<Item> directory(String path) throws IOException, InterruptedException {
                return run("GET", "directory", path, null)
                        .lines()
                        .map(line -> {
                            var f = ServiceWire.parse(line);
                            return new Item(
                                    f.get(0),
                                    new FileInfo(
                                            ServiceWire.flag(f.get(1)),
                                            Long.parseLong(f.get(2)),
                                            java.time.Instant.parse(f.get(3))));
                        })
                        .toList();
            }

            public List<String> list(String path) throws IOException, InterruptedException {
                return ServiceWire.parse(run("GET", "ls", path, null));
            }

            public FileInfo stat(String path) throws IOException, InterruptedException {
                var f = ServiceWire.parse(run("GET", "stat", path, null));
                return new FileInfo(flag(f.get(0)), Long.parseLong(f.get(1)), java.time.Instant.parse(f.get(2)));
            }

            public Preview preview(String path) throws IOException, InterruptedException {
                var f = ServiceWire.parse(run("GET", "cat", path, null));
                return new Preview(f.get(0), flag(f.get(1)));
            }

            public void createDirectories(String path) throws IOException, InterruptedException {
                run("POST", "mkdir", path, null);
            }

            public void delete(String path) throws IOException, InterruptedException {
                run("DELETE", "rm", path, null);
            }

            public void move(String path, String target) throws IOException, InterruptedException {
                run("POST", "mv", path, target);
            }

            public long upload(String path, java.nio.file.Path local) throws IOException, InterruptedException {
                return Nuntius.this.upload(tree, path, local);
            }

            public long download(String path, java.nio.file.Path local) throws IOException, InterruptedException {
                return Nuntius.this.download(tree, path, local);
            }
        };
    }

    /// Copies a local file into the given tree and returns the uploaded byte count.
    ///
    /// @param tree name of the shared file tree
    /// @param path path within the selected file tree
    /// @param local file on the client machine
    /// @return the number of bytes accepted by the server
    /// @throws java.io.IOException if the request fails or the response cannot be read
    /// @throws InterruptedException if interrupted while waiting for the response
    private long upload(String tree, String path, java.nio.file.Path local)
            throws java.io.IOException, InterruptedException {
        var request = HttpRequest.newBuilder(
                        endpoint().resolve("/file-ops/upload?tree=" + segment(tree) + option("path", path)))
                .timeout(longTimeout)
                .PUT(HttpRequest.BodyPublishers.ofFile(local));
        if (token != null) request.header("Authorization", "Bearer " + token);
        var response = http.send(request.build(), HttpResponse.BodyHandlers.ofString(StandardCharsets.UTF_8));
        checkStatus(response);
        return Long.parseLong(text(response));
    }

    /// Downloads a file of `tree` to `local`. The bytes go to a temporary file next to `local`, which
    /// replaces `local` only once the length announced by the server has been received: on any failure
    /// `local` is left as it was and the temporary file is deleted. Returns the number of bytes.
    ///
    /// @param tree name of the shared file tree
    /// @param path path within the selected file tree
    /// @param local file on the client machine
    /// @return the number of bytes saved locally
    /// @throws IOException if the transfer is cut, or if the response carries no
    ///     `Content-Length` (a server older than this client, or a proxy that removed it), in
    ///     which case nothing is written
    /// @throws InterruptedException if interrupted while waiting for the response
    private long download(String tree, String path, java.nio.file.Path local)
            throws java.io.IOException, InterruptedException {
        var request = HttpRequest.newBuilder(
                        endpoint().resolve("/api/files/" + segment(tree) + "/download?path=" + segment(path)))
                .timeout(longTimeout);
        if (token != null) request.header("Authorization", "Bearer " + token);
        var response = http.send(request.build(), http.stream());
        try (var in = response.body()) {
            if (response.statusCode() != 200)
                throw new HttpStatusException(
                        response.statusCode(), new String(in.readNBytes(4096), StandardCharsets.UTF_8));
            long expected = response.headers()
                    .firstValueAsLong("Content-Length")
                    .orElseThrow(() -> new IOException(MISSING_LENGTH));
            return io.fginc.legio.operations.Downloads.copy(in, local, expected);
        }
    }

    boolean deploy(String id, java.nio.file.Path jar) throws IOException, InterruptedException {
        var request = HttpRequest.newBuilder(endpoint().resolve("/compute/deploy?id=" + segment(id) + "&format=fields"))
                .POST(HttpRequest.BodyPublishers.ofFile(jar))
                .timeout(longTimeout);
        if (token != null) request.header("Authorization", "Bearer " + token);
        var response = http.send(request.build(), HttpResponse.BodyHandlers.ofString(StandardCharsets.UTF_8));
        checkStatus(response);
        return flag(text(response));
    }

    io.fginc.legio.operations.OperatorReports.Progress datasets(String path) throws IOException, InterruptedException {
        var response = send("GET", path, null, operationTimeout);
        checkStatus(response);
        return new io.fginc.legio.operations.OperatorReports.Progress(
                text(response),
                "RUNNING"
                        .equals(response.headers()
                                .firstValue("X-Legio-Job-State")
                                .orElse("")));
    }
}

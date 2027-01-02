<!-- Keep in sync with README.fr.md. -->

# Nuntius · Java 17 HTTP client

[Français](README.fr.md)

The standalone client works from Java 17 on. The same JAR uses virtual threads from Java 21 on.
On Java 17, each active subscription uses two platform threads in the background to read and
monitor the stream. Use `try-with-resources` to close the client and its subscriptions.
The Spring Boot and Quarkus integrations still require Java 21. The server and the embedded members
stay on Java 25.

A remote application uses a single direct dependency. Gradle and Maven fetch
[`legio-api`](../legio-api/README.md) and [`legio-operations-api`](../legio-operations-api/README.md) with the client. The rest comes from the JDK, including `java.net.http`.
The client starts no member, discovers no peer and opens no listening port.

```kotlin
dependencies { implementation("io.fginc.legio:legio-nuntius:$legioVersion") }
```

Use the same version for the server and the client. In a modular application,
declare `requires io.fginc.legio.nuntius;`. The module exposes the contracts `io.fginc.legio.api` and `io.fginc.legio.operations` transitively.

```java
import io.fginc.legio.api.Legio;
import io.fginc.legio.nuntius.Nuntius;
import java.net.URI;
import java.time.Duration;

class Exemple {
    public static void main(String[] args) {
        URI uri = URI.create("http://127.0.0.1:8080");
        try (Legio client = Nuntius.connect(uri, System.getenv("LEGIO_HTTP_TOKEN"))) {
            var villes = client.map("cities");
            String ancienne = villes.put("FR", "Paris", Duration.ofMinutes(5));
            System.out.println(villes.get("FR"));
            System.out.println(villes.remove("FR"));
        }
    }
}
```

On a text map, `put` and `remove(key)` return the exact previous value, or `null` if the key was absent.
`Duration.ZERO` disables expiration. If you omit the duration, that of the map applies.
The empty string is a value. An entry of another type causes a `ClassCastException`
and stays intact. Use HTTPS outside the loopback interface.

When a map operation gets an HTTP error, `LegioException` keeps
`HttpStatusException` as its cause. Its `statusCode()` distinguishes, among others, the statuses 401 and 403.
A write that may have been applied, for example when its response is lost, causes an `UnknownOutcomeException`:
read the key again before any new attempt. Another `LegioException` reports a refused write, which you
can do again. Closing the client frees its resources.

The [typed maps](../legio-api/README.md#typed-maps) use the same codecs
as the member. For an explicit threshold, pass a constant of
`io.fginc.legio.api.Consistency` to `map`. These map methods report network
errors through `LegioException`. The detailed documents of the server are available through `Nuntius.reports()`.
The [Python client](../clients/python/README.md) and the [HTTP examples](../clients/README.md)
use the same protocol.

| Method | Server route | Notes |
|---|---|---|
| `observe().mapNames()` | `GET /api/maps?format=names` | names that can be read among the maps known to the cluster, without the system maps and the names that contain control characters. Empty list on a server without this format |
| `map(name).put(key, value)` | `PUT /v1/maps/<map>/entries/<key>` | 201 on creation, 200 with the previous value on replacement |
| `map(name).get(key)` | `GET /v1/maps/<map>/entries/<key>` | `null` for an absent entry |
| `map(name).remove(key)` | `DELETE /v1/maps/<map>/entries/<key>` | deleted value or `null` |
| `observe().maps()`, `observe().stats(name)` | `GET /api/maps?details=stats&format=fields`, `/map-ops/<map>/stats?format=fields` | catalog filtered by rights, and typed statistics |
| `map(name, level)` | `/v1/maps` and `/map-ops` | view with the level `null` (default), `ONE`, `QUORUM`, `ALL` or `AVAILABLE` for the operations on a key and the batches |
| `replicatedMap(name)` | `/replicated` | local view on the server that receives the request |
| `observe().clusterInfo()` | `GET /cluster/observe/cluster` | typed state of the cluster |
| `admin().deploy(id, jar)` | `POST /compute/deploy?format=fields&id=…` | authenticated operator, returns `false` if already deployed |

## Maps, administration and reports

The methods `map` and `replicatedMap` return the interfaces of `legio-api`,
`LegioMap` and `LegioEntries`. Use these types or `var` for your declarations.
The partitioned and replicated views offer `containsKey`, `size` and `clear` (operator).
The partitioned views also offer `putIfAbsent`, `setTtl`, `replace` and `page(cursor, limit)`,
as well as `removeAll` and `executeOnEntries` with a predicate (operator).
In front of a database, they have `evict`, `putTransient` and `loadAll(keys, replace)`, as well as
`evictAll` and `flush` (operator). `flush` and `evictAll` wait up to one hour for the server to respond by default. See
[their guarantees](../docs/reference/maps.md#act-on-the-memory-or-on-the-storage-alone).
`getAsync`, `putAsync`, `setAsync`, `removeAsync`, `deleteAsync` and `putAllAsync` send at most 64 requests at a
time and accept 1,024 of them. See [the asynchronous operations](../docs/reference/maps.md#asynchronous-operations).
For filtered pagination with an offset, see [map inspection](../legio-api/README.md#map-inspection).

Use `observe().info()` to read the state of the member and `observe().persistence()` to
follow the recovery. To create a cluster backup with a timestamped name, call
`admin().backupMaps(null)`. A restore with `admin().restoreMaps(name)` requires
persistent maps by default. To change the state of the cluster or an attribute, use
`admin().setClusterState(...)` or `admin().setAttribute(...)`.

To display a complete report, keep a reference of type `Nuntius` and import
`io.fginc.legio.operations.OperatorReports.Format`. Call `reports().info(Format.JSON)` for JSON
or `reports().info(Format.TEXT)` for text. The other reports are `cluster`,
`attribute`, `persistence`, `maintenance`, `restart`, `datasets` and `outcome`.
`reports().datasets(id, Format.TEXT)` provides `body()` and `running()` in a single response.

To run a [workflow described in YAML](../docs/guides/workflow-files.md), `Nuntius.workflows()` offers `check`,
`submit` and `status`. `submit(Files.readString(file), Map.of("day", "2026-12-31"), Format.JSON)` returns the receipt.

## Remote compute and CP sessions

Use [the plans and examples of Legio](../legio-api/README.md#compute-and-coordination)
with `client.compute()` and `client.openSession(Duration.ofSeconds(30))`. Keep
the same address during a CP session. If the server restarts or the lease expires,
`Coordination.Lost` means that you must abandon the lock tokens.
Closing the client also closes its sessions.

The owner of a lock is the session, not the thread: keep the token returned by `tryLock`. The methods `getFence`,
`getLockCount`, `isLockedByCurrentThread` and `lockInterruptibly` stay on the
[members](../docs/reference/cluster.md#lock-ownership-and-interruption). After an interrupted `tryLock`, close the
session: the server may have taken the lock for it.

A session gives access to the [atomic counters](../docs/reference/cluster.md#atomic-counters)
through `get`, `set`, `addAndGet`, `getAndAdd` and `compareAndSet`. `getAndSet`, the functions (`alter`) and
the asynchronous variants are available only from a member. A change that fails with an
`IOException`, an `HttpStatusException` 503 or `Coordination.Lost` may have been applied: read the
value again before you retry.

It also changes the [permits of a semaphore](../docs/reference/cluster.md#semaphore-permits) through `drainPermits`,
`increasePermits` and `reducePermits`. If the server lacks the capability `cp-semaphore-permits/1`, the call throws
`UnsupportedCapabilityException`, and nothing changes. A change out of bounds gives an `HttpStatusException` 409.
After a lost response, read `availablePermits` again, or close the session if the call was `drainPermits`.

It also writes to the [CP maps](../docs/reference/cluster.md#cp-maps-and-transactions) without reading them first, through
`putIfAbsent`, `set` and `delete` on `session.map(…)`. If the server lacks the capability `cp-map-writes/1`, the call throws
`UnsupportedCapabilityException`, and nothing changes. After a lost response, read the key again: a second `putIfAbsent`
can find the value of the first one.

### Atomic reference

`client.atomicReference(name, codec)` gives the same [atomic reference](../docs/reference/cluster.md#atomic-references)
as on a member, with `get`, `set`, `getAndSet` and `compareAndSet`, without a session. Use the operator token.

```java
var actif = client.atomicReference("tarif-actif", Codec.TEXT);
if (actif.compareAndSet("2026-12", "2027-01")) System.out.println("Rate 2027-01 in effect");
```

The client never sends an operation twice. If the response to a change is lost,
`UnknownOutcomeException` asks you to read the value again before you retry. If the server lacks the capability
`atomic-reference/1`, the call throws `UnsupportedCapabilityException`, and nothing changes.

### Countdown latch

`client.countDownLatch(name)` gives the same [countdown latch](../docs/reference/cluster.md#count-down-latches)
as on a member, with `trySetCount`, `countDown`, `getCount` and `await`, without a session. Use the operator token.

```java
var chargements = client.countDownLatch("chargements-2026-12-31");
if (!chargements.await(Duration.ofMinutes(5))) System.out.println("Still missing: " + chargements.getCount());
```

A wait holds one HTTP request, for at most 300 seconds. The client never sends an operation twice. If the
response to a `countDown` is lost, it throws `UnknownOutcomeException`: do not call it again, it might count for
another participant. If the server lacks the capability `count-down-latch/1`, the call
throws `UnsupportedCapabilityException`, and nothing changes.

### Queries and tasks

To query a map, use `compute().query(plan, cursor, limit)`.
To count its entries or its distinct values, call `compute().count(name, action)`
with `Compute.Action.COUNT` or `Compute.Action.DISTINCT`.
List the applications with `compute().applications()` and remove an application
with `compute().undeploy(id)`. To deploy a JAR, use `admin().deploy(id, jar)`.

To [submit a detached computation](../legio-api/README.md#detached-computation), keep
the identifier before the call to `compute().submitDetached(...)`. An interruption
can occur after the cluster has taken charge of the computation. To recover, use the same identifier.
`compute().result(id)` returns a `JobResult` with `value()` or a
map reference. An expired result throws `HttpStatusException` with status 410.
`cancel` keeps the identifier. `removeJob` frees it.

For a [durable batch](../legio-batch/README.md#run-without-a-java-application), `DurableSubmissions.on(client)`
offers `freezeCode(jars)`, `freezeMap(map, name)` and `submitDurable(request)`. After an
`UnknownOutcomeException`, send the same request again.

## File download

`files(tree).download(path, destination)` first writes to a temporary file in the same folder
(`.legio-*.part`). Once it has received the size announced by `Content-Length`, it replaces the destination
in a single atomic move, or by a simple replacement if the file system does not
allow it. A lost connection throws an `IOException`, leaves the destination intact and deletes the
temporary file. The caller has nothing to rename.

Without `Content-Length`, the client refuses the download before it writes, because it could
not detect a truncation. Check that the server sends this header and
that any proxies pass it on.

## Distributed structures

The services of [Legio](../legio-api/README.md#services) return Java values directly.
The service methods that may contact the server declare `IOException`
(including `HttpStatusException`) and `InterruptedException`. Use the same version number on both sides.

```java
static void traiter(Legio client) throws Exception {
    var travaux = client.queue("jobs", 32);
    if (travaux.offer("batch 42")) {
        String prochain = travaux.poll(Duration.ofSeconds(5));
        if (prochain != null) System.out.println(prochain);
    }
    System.out.println(client.counter("lots").incrementAndGet());
}
```

A counter returns the total of the copy of the server it contacts. `client.counter("lots").session()` always reads its own
changes and does not go back when the client changes server. Otherwise, it throws `StaleReplicaException`. See
[Counters and sessions](../docs/reference/services.md#counters-and-sessions).

`offer` also accepts a duration and then waits for a free place. Like `contains` and `size` of a set and `publishAll` of a topic, this is an
[optional operation](../docs/reference/services.md#capabilities-and-errors) of the server. The page
[Collections and services](../docs/reference/services.md) lists what Nuntius offers and what
stays reserved for the members.

`client.multiMap("orders")` associates several distinct values with a key, with the undeclared exceptions
of the maps. It is an optional operation of the server. See [MultiMap](../docs/reference/multimap.md).

`client.ringBuffer("measurements", 1000)` reads the latest elements, as often as you want, by sequence number, with the undeclared
exceptions of the maps. It is also an optional operation of the server. See [RingBuffer](../docs/reference/ring-buffer.md).

`client.list("steps")` reads and changes an ordered list by index, and goes through it page by page. It is also an optional
operation of the server. See [List](../docs/reference/list.md).

`client.objects()` lists, measures and destroys the objects of any type, on the CP members too, with the operator
token. It is an optional operation of the server. See [Distributed objects](../docs/reference/objects.md).

An empty queue gives `null` after the requested time. An empty string is still a value.
The maximum wait is five minutes. If the call is interrupted after the request was sent, the server
may already have removed an element. Avoid automatic retries of writes.

## Live events

```java
static long lire(Legio client, long curseur) throws Exception {
    try (var flux = client.topic("actu", 128).subscribe(curseur)) {
        while (true) {
            var evenement = flux.poll();
            if (evenement == null) continue;
            if (evenement.kind() == io.fginc.legio.api.Services.Kind.LOST) {
                System.err.println("Messages lost, resynchronization needed");
            } else {
                System.out.println(evenement.value());
            }
            return evenement.cursor();
        }
    }
}
```

Start at `-1` to read the oldest available message. The returned cursor gives
the next expected message. A `LOST` event indicates a gap, of unknown size
if `count()` is `-1`. To listen to a map, use `client.watch("cities", "FR")`.
A `null` key follows the whole map. After a first connection, a network cut, ten seconds
without a line or a 5xx response when it reconnects trigger a new attempt with a delay that
grows from 250 ms to 5 s. A 401 or 403 refusal stops the reading. The client resumes from the
last complete frame.

`client.map("cities").addEntryListener(...)` calls a listener for the whole map, for a key or for a
`MapPredicate`, with the codecs of the view. It is the same method as on a member. See
[Listen from a client](../docs/reference/maps.md#listen-from-a-client). `replicatedMap(...)` has the same methods,
`queue(...)` and `crdtSet(...)` have [`addItemListener`](../docs/reference/services.md#listen-to-a-queue-or-a-set). Each listener holds
one stream and one thread until `close()`, or until the client is closed. See also [the protocol and the possible losses](../legio-server/README.md#live-events).

`client.map("orders").follow(predicate, follower)` gives the chosen entries, then their changes. The module
[`legio-query-cache`](../legio-query-cache/README.md) turns it into a local copy that you can read. When the stream is cut, everything is in doubt
until it is loaded again from a server that is ready.

To be called for each message, register a listener:

```java
static void suivre(Legio client, long curseur) throws Exception {
    var actu = client.topic("actu", 128);
    try (var ecoute = actu.addMessageListener(curseur, message -> System.out.println(message.value()))) {
        actu.publishAsync("hello").whenComplete((sequence, erreur) -> System.out.println(sequence));
        attendre();
    }
}
```

The listener resumes by itself after the last message processed, on any server of the list that is ready. The callbacks
run on a thread of the client, reserved for this listener. The registration throws an `IllegalArgumentException` if the
capacity differs from that of the topic. A final refusal along the way reaches `onEnd`. Keep `message.cursor()`
to resume after a stop: named positions stay reserved for the members. See
[Listen to a topic](../docs/reference/services.md#listen-to-a-topic).

## Configuration

Pass the URL of the server, as a `URI` or as text, and the token to `Nuntius.connect`. Without a token, access is anonymous.

```java
try (Legio client = Nuntius.connect("http://localhost:8080", System.getenv("LEGIO_HTTP_TOKEN"))) {
    System.out.println(client.map("cities").get("FR"));
}
```

The text designates a single server and starts with `http://` or `https://`, otherwise `connect` throws an
`IllegalArgumentException`. For several servers, pass a [list](#failover-between-servers).

To trust a private certificate authority for this client, pass an initialized
`javax.net.ssl.SSLContext` as `context`. Each setting is optional. The same configuration
accepts one URI or a list and also applies to readiness probes. It leaves the JVM defaults intact.

```java
var config = new io.fginc.legio.nuntius.NuntiusConfig()
        .connectTimeout(java.time.Duration.ofSeconds(3))
        .requestTimeout(java.time.Duration.ofSeconds(12))
        .sslContext(context);
try (Legio client = config.connect(URI.create("https://a.example"), System.getenv("LEGIO_HTTP_TOKEN"))) {
    System.out.println(client.map("cities").get("FR"));
}
```

By default, a new connection has five seconds to open. A map request has 30 seconds,
a portable call such as a latch operation has one minute and a batch has one hour.
`requestTimeout` sets a common base timeout per HTTP request. Nuntius adds any explicit
server wait, for example when polling a queue or acquiring a lock. Readiness probes and
session close keep their shorter upper bounds. The timeout does not limit idle time
on an open event stream.

## See also

[Reference](../docs/reference/compute.md#code-and-languages) · [ARCHITECTURE.md](../docs/ARCHITECTURE.md) (HTTP v1 clients) ·
demos of [`legio-examples`](../legio-examples/README.md): `nuntius` (this client), `client-v1` (the v1 protocol) ·
the [`legio`](../legio-cli/README.md) command, built on this client.

## Failover between servers

Pass a list of trusted origins of the **same cluster**, all in HTTPS
(HTTP on the loopback interface). It is up to your configuration to list servers of the same cluster.

```java
var serveurs = java.util.List.of(URI.create("https://a.example"), URI.create("https://b.example"));
try (Legio client = Nuntius.connect(serveurs, System.getenv("LEGIO_HTTP_TOKEN"))) {
    System.out.println(client.map("cities").get("FR"));
}
```

With a list, even of a single address, each new call starts with an anonymous round
trip to `GET /health/ready` (at most two seconds per candidate). The client first tries
the last server selected, then the others in circular order, once each. It requires
a 200 status and the header `X-Legio-Protocol: nuntius/1`. A 401 or 403 response stops
the selection. If no server is suitable, a `LegioException` is thrown before any application request is sent.
The next call evaluates the availability again. The direct form `connect(URI, token)` stays without a probe.

For an [optional operation](../docs/reference/maps.md#capabilities-of-a-server), the selection also sets
aside the servers that do not announce it. Without a candidate, `UnsupportedCapabilityException` is thrown before
anything is sent. The direct form sends the operation: an older server refuses it without writing anything and
the client throws the same exception.

A failure after the probe can leave the outcome of a write unknown. Nuntius never sends
that operation again to the fallback server. A CP session and an SSE subscription stay on their original
server, including when the stream reconnects. For an operation that targets a specific node
(maintenance, local state, local iteration), use the direct form or a list with one address.

## Injection into a Java 21 application

Choose one dependency for your application. These modules use the version of Legio
and provide a singleton available under the types `io.fginc.legio.api.Legio` and
`io.fginc.legio.nuntius.Nuntius`. The container closes the client at shutdown. Business code can therefore
receive `Legio` through its constructor and keep the same calls as with an embedded member.

| Application | Gradle Kotlin dependency | Injection example |
| --- | --- | --- |
| Spring Boot 4 | `implementation("io.fginc.legio:legio-nuntius-spring-boot-starter:$legioVersion")` | `@org.springframework.stereotype.Service` |
| Quarkus 4 with ArC | `implementation("io.fginc.legio:legio-nuntius-quarkus:$legioVersion")` | `@jakarta.inject.Singleton` |

In `application.properties`, give one or more origins of the same cluster.
Define `LEGIO_CLIENT_TOKEN` in the secret manager of the application if
the server requires a token. This variable corresponds to the property `legio.client.token`.

```properties
legio.client.servers=https://a.example,https://b.example
legio.client.connect-timeout=PT3S
legio.client.request-timeout=PT12S
```

Both timeout properties are optional positive ISO 8601 durations. To supply an `SSLContext`,
declare a Spring bean with `@Bean("legioClientSslContext")` or a Quarkus producer with
`@Produces @Named("legioClientSslContext")`. Without that bean the client uses the JDK TLS defaults.

Example for Spring Boot. With Quarkus, replace `@Service` and its import
with `@jakarta.inject.Singleton`.

```java
import io.fginc.legio.api.Legio;
import org.springframework.stereotype.Service;

@Service
public class Capitales {
    private final Legio legio;

    public Capitales(Legio legio) {
        this.legio = legio;
    }

    public String lire(String pays) {
        return legio.map("cities").get(pays);
    }
}
```

- **Spring Boot** enables the configuration when `legio.client.servers`
  is set, and gives priority to a `Legio` bean provided by the application.
- **Quarkus** discovers the CDI producer in the JAR. The servers are required at the
  first injection. The fallback producer gives priority to the bean of the application.
- Both integrations use the [failover between servers](#failover-between-servers).
  The HTTP calls are synchronous. Run them on a thread that allows blocking operations.
- To start a Spring Boot member on Java 25 with the Spring cache, choose the
  [embedded starter](../legio-spring-boot-starter/README.md). Adding both starters
  would also start a member with the default configuration.

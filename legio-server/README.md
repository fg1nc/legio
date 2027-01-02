<!-- Keep in sync with README.fr.md. -->

# legio-server

[Français](README.fr.md)

A standalone Legio node, for Docker and Kubernetes: it starts `LegioNode.start()`, then serves on an HTTP
port a small API (string maps, health, metrics, cluster state), the client protocol v1 and the
[web console](../docs/reference/observability.md#web-console). It stores only the data of the cluster and does not need the
classes of your applications.

- **Depends on**: [`legio-core`](../legio-core/README.md), [`legio-metrics`](../legio-metrics/README.md),
  [`legio-reports`](../legio-reports/README.md), slf4j (rendered by Logback, `src/main/resources/logback.xml`) and `jdk.httpserver`.
  It uses only `io.fginc.legio`, `io.fginc.legio.api` and `io.fginc.legio.spi`, never `io.fginc.legio.internal`.
- **Main class**: `io.fginc.legio.server.LegioServer`. An embedded application can also
  call `HttpApi.local(legio)` (module `io.fginc.legio.server`, loopback interface, without authentication):
  this is what the demos do.

The common modules are included and enabled. See [what the server contains](../docs/guides/modules.md#server-and-console).

## Start

```bash
./gradlew :legio-server:run                           # one node, inside Gradle
./gradlew :legio-server:installDist
legio-server/build/install/legio-server/bin/legio-server   # or `legio-server` after ./gradlew devInstall
./gradlew :legio-server:jibDockerBuild                # local image legio-server:<version> and :latest
export LEGIO_CLUSTER_SECRET="$(openssl rand -base64 32)"
docker compose -f docker/compose.yaml up -d           # three nodes, with this secret
```

To download the server of the public beta, use
`docker pull ghcr.io/fg1nc/legio:0.11.0`. The image runs on Linux amd64 and arm64.
For a reproducible deployment, pin the digest given in the
[release notes](https://github.com/fg1nc/legio/releases).

The image runs as uid/gid 1000, never as root: a mounted volume must be writable by this
user (`chown 1000:1000`, or `fsGroup: 1000` in Kubernetes). The compose file runs it
read-only (`/tmp` in `tmpfs`), with no capability, and publishes the API only on the loopback interface of
the machine (`127.0.0.1`, port chosen by Docker: `docker compose port --index 1 node 8080`).

You give the settings as options or as variables, with the same name: `--seeds` or `LEGIO_SEEDS`.
`legio-server --help` shows the common options, `--help-all` shows them all. With Docker, add them
after the image name. See [Configuration](../docs/reference/configuration.md#configuration).

```bash
legio-server --cluster-name=demo --http-port=8080
```

Without Docker, several nodes on one machine find each other by multicast; without a cluster secret or
TLS, their cluster port listens on `127.0.0.1` and they stay on the machine (see
[Security](../docs/reference/security.md#security)); the HTTP API has [its own address](#listen-address);
the ports (5701, 5702… for the cluster, 8080, 8081… for the API) shift by themselves. The startup writes
the published URL and the URL of the console:

```
Legio server 127.0.0.1:5701 (43afb993) ready, HTTP API on port 8080, published as http://127.0.0.1:8080/
HTTP API for this machine only, since it asks for no token. To open it to the other machines, set LEGIO_HTTP_TOKEN, or LEGIO_HTTP_BIND_ADDRESS=0.0.0.0 to open it without access control
Web console: http://localhost:8080/
```

```bash
curl -X PUT --data monde localhost:8080/maps/demo/bonjour
curl localhost:8080/maps/demo/bonjour
```

The Jib image starts from `eclipse-temurin:25-jre`, pinned by digest, exposes ports 5701 and 8080, sets
`-XX:MaxRAMPercentage=70 -XX:+ExitOnOutOfMemoryError` and sets `LEGIO_MULTICAST=false`: give it
`LEGIO_SEEDS` (a DNS name that resolves to all the nodes). It also sets `LEGIO_HTTP_BIND_ADDRESS=0.0.0.0`: the
published ports of the container then decide who reaches the API. On `SIGTERM`, the server tries to hand over its
data before it exits, with no guarantee of success. For Kubernetes, use the [Helm chart](../charts/legio/README.md).

The image chooses the G1 garbage collector through `JDK_JAVA_OPTIONS`. In a small container, Java would take
Serial, which can stop a member for more than a second. G1 uses more processor: with a strict limit of 0.25
processor, the computations are slower than with Serial. To take another one, replace the variable:
`-e JDK_JAVA_OPTIONS=-XX:+UseZGC`. Do not put it in `JAVA_TOOL_OPTIONS`: Java refuses to start with two
garbage collectors.

Started by `./gradlew :legio-server:run` or by the script of the distribution, the server also has
`-XX:+ExitOnOutOfMemoryError`: when it runs out of memory, it stops and the other members take over its
partitions. With `java -cp …` or from an IDE, add the option yourself.

## JDBC

The server embeds Apache Avatica and Calcite. JDBC stays disabled by default.
To open the port on the loopback interface and allow two tables read-only, run

```bash
./gradlew :legio-server:run --args='--jdbc --jdbc-tables=orders,samples'
# Or with the installed distribution
LEGIO_JDBC=true LEGIO_JDBC_TABLES=orders,samples legio-server
```

Connect the [Legio driver](../legio-jdbc/README.md) to `jdbc:legio://127.0.0.1:8765` without credentials.
With `--jdbc` alone, the catalog is empty. The server loads no demo data.
An allowed map appears as soon as a member declares its columns in
[`SqlMaps`](../legio-jdbc-server/README.md). Use the exact names, separated by commas.

To limit access per account, replace `--jdbc-tables` with `--jdbc-readers-file=/run/secrets/jdbc`.
The file contains one line `user:password:orders,samples` per reader, with a secret
distinct from the HTTP token, without a colon and of at least 16 characters. Protect this file.
The readers are mandatory when the HTTP API requires authentication, unless an
[extension](#extensions) signs the users in. The HTTP tokens do not open JDBC.
Outside the loopback interface, `--jdbc-bind-address` requires readers or such an extension, and HTTPS. JDBC reuses the certificate of
the HTTPS API and then uses a URL like `jdbc:legio:https://sql.example.org:8765`.
The `--jdbc-port` port must be free. The value 0 asks for a port assigned by the system and displayed at startup.
`--jdbc-max-rows` limits each result to 100,000 rows by default.

### Managed tables and writes

To create the table `customers` and keep its schema and its data on this machine, run

```bash
./gradlew :legio-server:run --args='--jdbc --jdbc-writable-tables=customers --jdbc-persistent-catalog --persistent-maps=customers --data-dir=./legio-data'
```

Connect to `jdbc:legio://127.0.0.1:8765`. Run the statements one by one.

```sql
CREATE TABLE customers (id BIGINT PRIMARY KEY, name VARCHAR(100) NOT NULL, city VARCHAR(100));
INSERT INTO customers (id, name, city) VALUES (42, 'Camille', 'Lyon');
UPDATE customers SET city = 'Paris' WHERE id = 42;
SELECT * FROM customers WHERE id = 42;
DELETE FROM customers WHERE id = 42;
```

The table reserves a name in `SqlMaps`. The distributed map `customers` contains `Row`
values indexed by a Java `Long` key. An existing Java declaration or a non-empty map
blocks the creation. Reserve these names for managed tables. A direct Java write can
bypass the schema. The [SQL limits](../legio-jdbc-server/README.md#writes-by-key)
also apply to prepared statements.

`--jdbc-writable-tables` grants reading, creation and writes to all local clients.
For named accounts, use only the readers file and add for example
`:write=customers` at the end of the line of the authorized account. The other accounts stay read-only.
Enable the persistence of the catalog on **all** the storage members, even those without a JDBC listener.
It keeps the definitions of `SqlMaps`. The data also needs `--persistent-maps=customers`.
To test the restart, stop the server before the DELETE, run the same command again and repeat the SELECT.
With these two options, [the backup of the maps](../legio-backup/README.md#sql-catalog) includes
the SQL definitions and the rows. Enable the persistence of each managed table, even an empty one,
on the source and target clusters. The rights and the passwords remain specific to the target server.

### Change and delete tables

An account with the write right can add a nullable column to a managed table.
The old rows return `NULL` in this column. Prepare the queries again after a
schema change.

```sql
ALTER TABLE customers ADD COLUMN country VARCHAR(80);
UPSERT INTO customers (id, name, city, country) VALUES (42, 'Camille', 'Lyon', 'France');
```

Two operations need an additional authorization. `TRUNCATE TABLE` erases the rows
and keeps the table. `DROP TABLE` also deletes its definition. The server refuses these two
operations on a declared or discovered Java map. Back up your data before any deletion.

- Locally, add `--jdbc-destructive-tables=customers` to `--jdbc-writable-tables=customers`.
- Per account, use for example `operator:<secret>:customers:write=customers:destroy=customers`
  in the readers file. Replace `<secret>` with a distinct password of at least 16 characters.
  A deletion authorization must cover a table that is already writable.

The JDBC gateways coordinate the schema changes with the single-key writes.
A conflicting operation can return `40001`. This coordination uses a replicated map.
It assumes a connected cluster. Direct Java writes do not take part in this coordination.

### Discovery of the maps

`--jdbc-discover` enables the detection of compatible maps, read-only. With accounts or
a local list, it is limited to the allowed names. **Without a local list, all the compatible application
maps become readable**, including future maps. The names reserved for Legio are excluded.
A `SqlMaps` declaration takes priority. Otherwise, the service examines at most 32 entries.
`Row` values give their columns. Scalar keys and values give `map_key` and `map_value`.

```sql
SELECT map_key, map_value FROM prices;
```

An empty map, incompatible types or a column that is always null in the sample prevent
the inference. An incompatible row outside the sample can make the read fail. Declare the
schema explicitly to guarantee stable columns and avoid the cost of the discovery.

## Maintenance

For a planned shutdown, follow the [maintenance guide](../docs/guides/maintenance.md).
`legio-server --supervise` allows the restart on demand after a drain
and the automatic relaunch after an unexpected exit. The drain stays active
after a restart until you explicitly bring the node back.

## Routes

| Route | Role | Access |
|---|---|---|
| `/health/live`, `/health/ready` | `UP` for live, `READY` or 503 (`JOINING` or `MAINTENANCE`) for ready | always open |
| [`/cluster/audit`](../docs/guides/audit.md) | GET of the last 256 requests to change the cluster on this server | operator token mandatory |
| `/cluster/maintenance` | GET for status tracking, PUT with `key=uuid@generation` and `value=start`, `resume`, `stop` or `restart`, with `heap=8g` to [change the Java heap](../docs/guides/maintenance.md#change-the-java-heap) at the restart | [local account, administrator Trusted Nodes profile or operator token](../docs/guides/maintenance.md) |
| `/health/safe/<1–300>` | waits up to this number of seconds for the cluster to be `SAFE`: `SAFE` or 503 `NOT_SAFE` (before a shutdown or a restart); a wait of at most 5 s is never refused (readiness probe), a longer one is limited to 2 at a time per caller address, 429 beyond that | always open |
| `/maps/<map>[/<key>]` | `GET`, `PUT` (`?ttl=<s>` deprecated, body up to 1 MiB, 413 beyond that), `DELETE` on strings; without a key (`<key>` in these routes), a page of `key=value` entries (`?limit=`, 1,000 by default, at most 10,000; `?cursor=`), the next one named by the `Legio-Next-Cursor` header, absent after the last one. `X-Legio-Consistency` header | per-map rights |
| `/stats/<map>` | statistics of the map (`?local`: this node only) | per-map rights |
| `/v1/maps/<map>/entries/<key>` | [client protocol v1](../clients/README.md) | per-map rights |
| `GET /api/observatory` | [Local measurements](../docs/reference/observability.md#web-console) of the JVM and p99 of the HTTP map reads, if the console is enabled | operator |
| `GET /api/observatory/about` | Version, build date, Java and system of this server, if the console is enabled | operator |
| `GET /api/observatory/traffic` | [Traffic of the Java and HTTP maps](../docs/guides/observatory-http.md) per member and for the cluster, over 30 seconds, if the console is enabled | operator |
| `GET /api/observatory/jvm?member=<uuid>&generation=<generation>` | [Resources of the selected JVM](../docs/guides/observatory-jvm.md), if the console is enabled | operator |
| `GET /api/observatory/cp` | [Local CP view](../docs/guides/observatory-cp.md), if the console is enabled | operator |
| `GET /api/observatory/streams` | [Stream counters of the member](#continuous-streams-and-cdc-lag), if the console is enabled | operator |
| `POST /api/observatory/streams/cursor` | [CDC lag of a partition](#continuous-streams-and-cdc-lag), read-only, if the console is enabled | operator |
| `POST /api/network?peers=west,east` | [Direct test from this member](#network-diagnosis) | operator |
| `/info` | cluster state in JSON (`?format=text`: text; `?shared=true`: [shared reading](../docs/reference/observability.md#web-console) for a page that refreshes) | operator |
| `/members` | members | operator |
| `/metrics` | Prometheus gauges of this node | operator, or [`metrics` right](../docs/guides/metrics-grafana.md#allow-prometheus-to-read-the-metrics) |
| `/cluster/state` | `GET` or `PUT ?value=ACTIVE\|FROZEN\|PASSIVE` | operator; `PUT`: see [administration without a token](#without-a-token) |
| `/cluster/tls` | certificates of **this** member, `{"expires":"…","reloads":1,"failures":0,"failure":null}`. `GET`: state. `POST`: first rereads the stores and renews the links; 409 with the reason in `failure` if they are refused. 404 without TLS. See [Renew the certificates](../docs/reference/security.md#renew-the-certificates) | operator; `POST`: see [administration without a token](#without-a-token) |
| `/`, `/api/files` | web console and its JSON API for the files (read-only) | operator |
| `/applications` | `GET`: deployed applications in JSON, `{"applications":[{"id":"billing-v2","classes":12,"bytes":48210,"deployedAt":"2026-12-21T10:15:30.123Z"}]}`, sorted by identifier (`?format=text`: table `ID CLASSES BYTES DEPLOYED`, empty without an application) | operator |
| `/applications/<id>` | `DELETE`: removes the application ([`undeploy`](../docs/reference/compute.md#code-and-languages)); 204, or 404 if none has this identifier | operator; see [administration without a token](#without-a-token) |
| `/api/maps` | JSON API of the maps, read-only (a client sees only its maps) | per-map rights |
| `/api/maps?format=names` | `GET` for the completion of [`legio`](../legio-cli/README.md). One name per line in UTF-8, without the system maps or the names that contain control characters | per-map rights |
| `/api/maps?details=stats` | `GET` gives the user maps and their statistics in JSON or with `&format=text` | read per name |
| `/api/maps/<map>` | `GET` gives the complete statistics in JSON | read |
| `/map-ops/<map>/keys`, `…/list` | `GET` gives a page of keys or entries | read |
| `/map-ops/<map>/size`, `…/contains/<key>` | `GET` returns an integer or a boolean | read |
| `/map-ops/<map>/putIfAbsent/<key>`, `…/replace/<key>` | `PUT` with the value as the body returns `true` if the condition is met, otherwise `false` | write |
| `/map-ops/<map>/putIfAbsentTtl/<key>` | `PUT` like `putIfAbsent`, with the time to live in `X-Legio-Ttl-Millis` (mandatory, 0: no expiration). A value already present keeps its time to live | write |
| `/map-ops/<map>/putMaxIdle/<key>`, `…/putIfAbsentMaxIdle/<key>` | `PUT` with the value as the body, the time to live in `X-Legio-Ttl-Millis` and the allowed idle time in `X-Legio-Max-Idle-Millis` (mandatory, 0: without this limit). The first returns the previous value, or 201 if there was none; the second returns `true` or `false` | write |
| `/map-ops/<map>/setTtl/<key>` | `PUT` without a body changes the time to live from `X-Legio-Ttl-Millis` (mandatory, 0: no expiration). `false` if the entry is absent or expired | write |
| `/map-ops/<map>/clear` | `DELETE` empties the map | operator |
| `/map-ops/<map>/removeAllWhere` | `POST` with a predicate as the body (`this = 'closed'`, `*` for everything) deletes the entries that match it and returns their number. [Guarantees and limits](../docs/reference/maps.md#entries-that-match-a-predicate) | operator |
| `/map-ops/<map>/executeOnEntries` | `POST` applies `SET`, `APPEND` or `REMOVE` to the entries that match a predicate and returns their number, for the [Legio clients](../clients/openapi.yaml) | operator with a token |
| `/map-ops/<map>/evict/<key>` | `DELETE` removes the entry from memory, without touching the [external storage](../docs/reference/maps.md#act-on-the-memory-or-on-the-storage-alone). `false` if it was not there | write |
| `/map-ops/<map>/evictAll` | `DELETE` does the same for all the entries | operator |
| `/map-ops/<map>/putTransient/<key>` | `PUT` with the value as the body writes to memory only, with the time to live of `X-Legio-Ttl-Millis` (optional, 0: no expiration) or that of the map | write |
| `/map-ops/<map>/flush` | `POST` without a body writes what is waiting to the external storage. The response comes at the end: 200, or 503 if not everything is confirmed, with the cause in the server log | operator |
| `/map-ops/<map>/loadKeys?replace=true\|false` | `POST` with at most 64 keys, one per line in URL-safe Base64 followed by `:`, loads them from the external storage and returns how many of them the map holds. `replace` (mandatory): also rereads those it already has | write |
| `/replicated/<map>/entries/<key>` | `GET`, `PUT`, `DELETE` on the local replicated copy, with asynchronous propagation | read or write per name |
| `/replicated/<map>/…` | same routes `keys`, `list`, `size`, `contains/<key>`, `clear` as under `/map-ops` | same rights |

To set a time to live, prefer `PUT /v1/maps/<map>/entries/<key>` with
the `X-Legio-Ttl-Millis` header in milliseconds. Only the historical
`PUT /maps/<map>/<key>` route accepts `ttl` in seconds. An unknown or repeated
query parameter on that write gives HTTP 400.

On `/maps`, `/v1/maps`, `/map-ops` and `/replicated`, the server counts the UTF-8 bytes of the
key **after** decoding the path. So `%C3%A9` represents two bytes. The inclusive limit
`LEGIO_HTTP_MAX_KEY_BYTES` (`--http-max-key-bytes`, positive integer) is 389,120 by default.
A longer key gives HTTP 414 with `{"error":"key_too_large"}` before any access to the entry.
The limit of the body stays independent (HTTP 413). This option changes neither the Java keys
nor their distribution between the members. The keys in query parameters are outside this setting.

JDK 25 separately limits the request line and the headers as a whole to 380 KiB by
default. The encoded URL, the map name and the headers use up this budget. A request that is too
long can therefore be cut off before it reaches Legio. If you raised this limit
and use keys of more than 380 KiB, adjust `LEGIO_HTTP_MAX_KEY_BYTES` too.

These routes handle strings. A Java value of another type, or of a class that the
server does not know, gives HTTP 409 on `GET`, `PUT` and `DELETE` of the entries `/v1/maps/<map>/entries/<key>` and `/maps/<map>/<key>`,
`PUT /map-ops/<map>/replace/<key>` and `PUT`, `DELETE /replicated/<map>/entries/<key>`; the value
stays intact, even with a concurrent write ([type-checked writes](../docs/reference/maps.md#type-checked-writes)).
`putIfAbsent` never changes a value that is present and returns `false`, whatever its type.
`DELETE /map-ops/<map>/clear` empties the map whatever the types.
A key rewritten more than 100 times by others during the check gives 503 without writing anything.

Encode the name and the key separately in UTF-8 in the URL. Under `/map-ops` and `/replicated`,
the `PUT` bodies accept UTF-8 text up to 1 MiB. The rights cover the same name
for both types of map. The `X-Legio-Consistency` header applies to the single-key operations
of the partitioned maps. The new routes refuse the names reserved for Legio.

Example of a page: `GET /map-ops/cities/keys?q=fr&offset=0&limit=10` returns
`{"matched":1,"offset":0,"limit":10,"keys":["FR"]}`. For `list`, the `entries` array contains
objects with `key` and `value`. The server filters by substring without case distinction, sorts, then
applies the pagination in memory (50 by default, at most 500). Add `&format=text` for text.

The suggested names come from the same sample as `/api/maps`. An empty map without a trace of a deletion
does not appear in it. If a member does not answer, the list can be partial.

As soon as `LEGIO_HTTP_TOKEN` or `LEGIO_HTTP_CLIENTS` is set, each request outside `/health` requires
`Authorization: Bearer <token>`; each token has at least 16 characters, otherwise the server
refuses to start. A token variable (or its `_FILE` form) that is set but empty also stops the
server: a Secret that is not filled in yet never leaves the API open. A 500 response never gives the message of the exception: the server
log gives it.

### Listen address

`LEGIO_HTTP_BIND_ADDRESS` (`--http-bind-address`) gives the address where the API listens: an IPv4 or IPv6 address of the
machine, or a name that resolves to it, without a port. An invalid address stops the server before it joins the cluster.

| HTTP access control | Setting absent | Address outside the loopback interface requested |
|---|---|---|
| None | `127.0.0.1`. The log says how to open it | Accepted, with a warning at startup |
| `LEGIO_HTTP_TOKEN`, `LEGIO_HTTP_CLIENTS` or an extension that signs users in | All interfaces | Accepted |
| Extension named but left out, without a token | All interfaces, 401 on every call | Accepted, 401 on every call |

`0.0.0.0` opens all the interfaces, IPv4 and IPv6. The Docker image and the Helm chart set it, with or without a token.
The `/health` probes follow the same address. When the API listens only on the loopback interface and the member is
announced at another address, the server does not publish its URL: it would lead the other machines to themselves.

### Probe port

`LEGIO_HTTP_PROBE_PORT` (`--http-probe-port`) adds a port that serves only `/health/live`, `/health/ready` and
`/health/safe/…`, at the same address as the API. Set it when an orchestrator restarts the server according to its probes:
this port has connections of its own, so the probes get an answer even when the API has all of its own in use
(`LEGIO_HTTP_MAX_CONNECTIONS`).

```bash
legio-server --http-port=8080 --http-probe-port=8081
curl http://localhost:8081/health/live
```

It answers in plain HTTP, even when the API uses HTTPS: a probe depends on no certificate, and its answer tells
only the state of the member. Do not publish this port to clients. The API still serves `/health` on its own port. The Helm
chart uses this setting.

### Without a token

Without `LEGIO_HTTP_TOKEN` or `LEGIO_HTTP_CLIENTS`, the API has no access control: keep this
mode for a development machine or a trusted network. By default, only the machine of the server
reaches it. Three protections remain, because the browser of anyone who reaches
the server could otherwise act as a relay for another site:

- `Host` must name this server: an IP address, `localhost`, the host of its published URL
  (`LEGIO_HTTP_ADVERTISE`) or of its member, or a name from `LEGIO_HTTP_ALLOWED_HOSTS` (comma-separated
  list, `*` for all). Otherwise 403: a page cannot point its own name
  to the server to read it (DNS rebinding).
- A request that can write (everything except `GET`, `HEAD`, `OPTIONS`) and carries an `Origin` header must
  come from the same origin as `Host`, or from a host of `LEGIO_HTTP_ALLOWED_HOSTS`. Otherwise 403: a
  form on another site writes nothing. The tools (`curl`, CLI, clients) send no
  `Origin`.
- The administration writes (`PUT /cluster/state`, `PUT /cluster/attribute`, `POST /cluster/tls`,
  `POST /cluster/persistence/…`, `DELETE /applications/<id>`) answer only to the loopback interface;
  from another machine, 403. A request relayed by a reverse proxy (`Forwarded`,
  `X-Forwarded-For` or `X-Real-IP` header) is not local: 403 too. A relay without a header
  (`kubectl port-forward`, SSH tunnel) cannot be told apart from a local call: anyone who can
  use it administers a server without a token. `/compute/` (deploying or running code) always requires the operator
  token.

The reads of a queue or a topic (`GET`) create nothing: an absent structure is empty, and
its capacity is set by its first write.

## Portable computation and coordination

The [HTTP operations](../clients/openapi.yaml) of `/portable/compute/`, `/portable/schedule/`,
`/portable/cp/`, `/portable/cp-semaphore/`, `/portable/cp-map/`, `/portable/reference/`, `/portable/latch/` and `/portable/object/`
accept POSTs in the `fields` format of at most 4 MiB. The computation plans name
predefined operations or a class that is already deployed. Uploading a trusted JAR stays
a separate administration operation.

| Access | Operations |
| --- | --- |
| Read right on the map | `query` |
| Write right on the map | `execute-on-key`, `execute-on-keys` |
| `batch-read` or `batch-control` right on the batch, or operator token | `batch`, `batch-page` |
| `batch-control` right on the batch, or operator token | `batch-control` |
| Operator or server without authentication | Description, inventories, states, previews and counts, `list` and `statistics` of the [objects](../docs/reference/objects.md) |
| Administration | `undeploy`, also accessible directly on the loopback interface without configured authentication |
| Operator token mandatory | Global changes, running and scheduling tasks, reading their result, starting and canceling computations, CP sessions, atomic references, countdown latches, `destroy` of an object |

The server keeps at most 256 HTTP CP sessions. Each request after `open` must come back to the
same server with `X-Legio-Session`. Protect this header like the operator token and keep
both out of the proxy logs. An expired lease, a closed session or a restarted server
returns HTTP 410. See [the coordination rules](../legio-api/README.md#cp-sessions).

## Distributed structures

The rules `read=name` and `rw=name` apply to the exact name of the structure. This name gives
the same rights for a map, a multimap, a queue, a counter, a set, a topic, a ring buffer and a list. Choose
distinct names if the rights differ. Reads require `read` or `rw`, `POST`
requests require `rw`, except `contains` and `sessionGet`. Only `id` works with any valid token without a right per name.

| Method and route | Result |
|---|---|
| `GET /structures/counter/<name>/get`, `POST /structures/counter/<name>/add` | Local counter, after adding the signed number given as the body for `add` |
| `POST /structures/counter/<name>/sessionGet`, `…/sessionAdd?delta=5` | Total and observation, on one line of fields. The body contains the previous observation, or nothing. A copy that is behind answers 412 without changing anything |
| `GET /structures/set/<name>/list` | Sorted elements |
| `POST /structures/set/<name>/add`, `…/remove` | Boolean that tells whether the element in the body changed the set |
| `POST /structures/set/<name>/contains`, `GET …/size` | Presence of the element in the body, number of elements |
| `POST /structures/queue/<name>/offer` | Boolean that tells whether the text in the body was added |
| `POST /structures/queue/<name>/offerWait?timeoutMillis=500` | Like `offer`, waiting for room from 0 to 300000 ms |
| `GET /structures/queue/<name>/size`, `…/peek` | Size, or first element without removal |
| `POST /structures/queue/<name>/poll?timeoutMillis=5000` | Removal of the first element, with an optional wait from 0 to 300000 ms. `waitMillis` remains compatible with older servers, and `wait` in seconds (0 to 300) is deprecated |
| `POST /structures/topic/<name>/publish` | Sequence number of the message in the body |
| `POST /structures/topic/<name>/publishAll` | Sequence number of the first message. Body in the `fields` format: a `+` then the message in base64url without padding, separated by dots |
| `POST /structures/multimap/<name>/add/<key>`, `…/remove/<key>` | Boolean that tells whether the value in the body changed the key. HTTP 409 if the key is full |
| `GET /structures/multimap/<name>/values/<key>`, `…/count/<key>` | Values in the order they were added, or their number |
| `POST /structures/multimap/<name>/removeAll/<key>` | Values removed with their key |
| `POST /structures/ringbuffer/<name>/add?ringCapacity=1000` | Sequence of the element in the body. With `overflow=refuse`, `-1` if the ring buffer is full |
| `GET /structures/ringbuffer/<name>/read?ringCapacity=1000&from=-1&max=64` | Elements from this position, and next position. `timeoutMillis` waits for the first one, from 0 to 300000 ms. HTTP 410 if elements are missing |
| `GET /structures/ringbuffer/<name>/bounds?ringCapacity=1000` | Oldest sequence, most recent sequence and number of elements |
| `POST /structures/list/<name>/add`, `…/insert?index=2` | Index of the element in the body, added at the end or inserted before this index. HTTP 409 if the list is full |
| `POST /structures/list/<name>/set?index=2`, `…/remove?index=2` | Element replaced by the body, or removed |
| `GET /structures/list/<name>/get?index=2`, `…/size` | Element, or number of elements |
| `GET /structures/list/<name>/page?limit=64&cursor=<cursor>` | Consecutive elements and cursor of the next page. Without `cursor`, the first page. HTTP 409 if elements have moved since the previous page |
| `GET /structures/id` | New identifier from the member |

Encode the name and the key as UTF-8 segments. The values are UTF-8 text limited to 1 MiB per request.
`publishAll` accepts at most 64 messages of 1 MiB, and 4 MiB of body. An invalid message makes the server refuse the whole batch.
The text responses end with a line break except for an empty string. With `format=json`,
the response is a JSON scalar, or an array for the set and the multimap. The `session` routes keep their line of fields. On an empty queue, `peek` and `poll` give
HTTP 204, even with `format=json`. An empty value gives HTTP 200.
If the head of the queue contains a Java object other than a string, `peek` and `poll` answer HTTP 409.
The element stays at the head and must be consumed with a compatible type.

On `poll`, `offerWait` and ring-buffer reads, an unknown or repeated parameter gives HTTP 400.
For `poll`, use only one of `timeoutMillis`, `waitMillis` or `wait`. Without a wait parameter,
the removal is immediate.

For queues and topics, the `capacity` parameter sets the capacity on first access.
The default values are 2147483647 and 128 respectively. Repeat the same value on each call.
Another value gives HTTP 400. The [console](../legio-cli/README.md#distributed-structures)
uses these routes in one-shot mode and in the shell.

For a [ring buffer](../docs/reference/ring-buffer.md), `ringCapacity` is mandatory. `read` and `bounds` return a JSON
object whose sequences are strings. The HTTP 410 error gives `oldest`, the oldest sequence kept,
and `resumeAt`, the position to resume from.

For a [list](../docs/reference/list.md), an index that it does not have gives HTTP 416, without changing anything. `page` returns a JSON object:
`elements`, and `next`, which is `null` after the last element. With `format=fields`, the line carries the cursor, or `~`, then the elements.

## Live events

Each request requires the read right on the exact name when tokens are configured.
The names and keys (`<name>` and `<key>` in the table) are encoded in UTF-8 in the URL. These routes return a
`text/event-stream` stream with one `data:` line per event, in JSON by default or with
`?format=text` for text. Disable the buffering of the proxy.

| GET route | Effect |
|---|---|
| `/events/maps/<name>?key=<key>` | Listens to the future changes. Without `key`, listens to all the keys. |
| `/events/entries/<name>?key=<key>&values=false` | Same listening, for the listeners of the common contract. `where=<predicate>` (a predicate) replaces `key` and keeps only the entries that match it. `values` is `true` by default. |
| `/events/replicated/<name>?key=<key>&values=false` | Listens to this server's copy of a replicated map, with the same parameters. |
| `/events/queues/<name>?values=false` | Listens to the elements of a queue: `ADDED` with the element in the new value, `REMOVED` with the element in the old one, without a key. Removes nothing and does not create the queue. |
| `/events/sets/<name>?values=false` | Same form, for this server's copy of a set. |
| `/events/follow/<name>?format=fields&where=<predicate>` | Gives the entries that match the predicate, then their changes, for `follow` and the local views. One line per call: `ENTRY`, `REMOVED`, `STALE`, `LOADED` or `UNREADABLE`, then the partition and its arguments. Without resumption: each connection gives everything again. |
| `/events/topics/<name>?capacity=128` | Reads the retained messages, then the following ones. The capacity is set on first access. |

```bash
curl -N -H "Authorization: Bearer $LEGIO_TOKEN" "$LEGIO_SERVER/events/maps/cities?key=FR"
curl -N -H "Authorization: Bearer $LEGIO_TOKEN" -H "Last-Event-ID: 42" "$LEGIO_SERVER/events/topics/actu"
```

The server sends an initial comment, then a comment about every two seconds
when there is no data. On reconnection, send back in `Last-Event-ID` the last `id` received
in a complete frame. For a topic, it gives the next sequence to read. If the buffer
no longer contains it, the stream reports the loss and resumes at the oldest available message.
A topic stream reads the primary again right after a message, then less and less often when
there are no messages, down to one read every two seconds: a message then arrives at most
two seconds late. An identity (or, without a token, an address) keeps at most 8 streams
open at a time, and the server at most half of `LEGIO_HTTP_MAX_CONNECTIONS`; beyond that, 429.
For a map, the identifier 0 lets the client signal a reconnection. The new listening then
starts with `EventsLost` with an unknown number. A local queue of 256 lines protects the listener
from slow readers. Its overflow and the losses reported by the primary are also indicated.

Example of a loss on a topic: `{"type":"EventsLost","partition":-1,"count":3}`.
The number or the partition is -1 when it is unknown. With `key` or `where`, the primary member
filters: the other changes do not reach this server and are not reported as lost.
An unreadable predicate gives 400. An encrypted map refuses `where` with 503. The [rules for entering and
leaving the predicate](../docs/reference/maps.md#one-key-or-a-predicate) are those of the listeners of a member.

## Configuration

All the `LEGIO_*` variables of the core apply. The [table of the reference](../docs/reference/configuration.md#configuration)
describes each setting, including those of the server (ports, HTTPS, tokens, HTTP limits, logs, OTLP). The most useful ones:

| Variable | Default | Effect |
|---|---|---|
| `LEGIO_HTTP_PORT` | 8080, or the next free one | When set, exactly this port or the server stops |
| `LEGIO_HTTP_BIND_ADDRESS` | `127.0.0.1` without access control, otherwise all interfaces | [Listen address](#listen-address) of the API |
| `LEGIO_HTTP_PROBE_PORT` | none | [Port reserved for the probes](#probe-port) `/health` |
| `LEGIO_HTTP_TOKEN` | none | Operator token, full access; at least 16 characters |
| `LEGIO_HTTP_CLIENTS` | none | One client per line: `name:token:read=map,rw=other`, `name:token:workflow` to run workflows, or `name:token:metrics` to read only `/metrics` ([rights](../docs/reference/security.md#security)) |
| `LEGIO_HTTP_TLS` | `true` if the node uses TLS | API over HTTPS (TLS 1.3) |
| `LEGIO_<NAME>_FILE` | none | Reads the variable `LEGIO_<NAME>` from a file: a mounted secret stays out of the environment of the process |
| `LEGIO_UI` | `true` | `false` disables the web console |
| `LEGIO_LOG_OPERATIONS` | `false` | [Log HTTP and JDBC access and compute requests locally](../docs/guides/audit.md), with or without extensions |
| `LEGIO_UPDATE_CHECK` | `false` | `true` reports a [new version](../docs/reference/configuration.md#new-version-available) of Legio in the logs |
| `LEGIO_EXTENSIONS` | none | [Extensions](#extensions) to start, by their name |
| `LEGIO_LOG_LEVEL` | `INFO` | Initial level of the server. `--log-level` takes precedence |
| `LEGIO_LOG_DIR` | none | Directory of the [log files](#local-log-history). Without this setting, no file |

`LEGIO_CP_VOTERS`, a variable of the core, also enables on the server the
[takeover of batches by another member](../legio-batch/README.md#resume-a-batch-on-another-coordinator)
and the [workflows](../legio-workflow-yaml/README.md#from-the-command-line-and-over-http).

An invalid configuration (HTTPS without a keystore, a badly written client, a port already taken) is written to the
log and stops the process with code 1. Security details: [Security](../docs/reference/security.md#security).

### Extensions

An extension adds to the server a sign-in (directory, badge…), a destination for the administration audit
or a member service, without recompiling Legio.

**Install.** Copy its JARs into the `drivers` folder, next to `lib`, or mount them in `/app/drivers` with
Docker. Then name it in `LEGIO_EXTENSIONS`. An extension runs in the process of the server, with all its
rights: install only trusted code.

**Sign-in.** The tokens of the server are always checked first. An extension that signs users in
makes authentication mandatory, even without a configured token. Each right is refused by default. In the audit, the
name of a user is preceded by that of the extension, for example `ldap:alice`.
The [JDBC service](#jdbc) follows the same rule: its `LEGIO_JDBC_READERS` accounts, then the extensions. See
[JDBC and extensions](#jdbc-and-extensions).
`Access.metrics()` opens `/metrics` and limits the caller to this route. If the caller also has rights on maps,
batches or workflows, `metricsOnly()` must return `false`. `Access.workflows()` opens the workflow files.

**Audit.** An audit extension receives each administration request once it has run, before the response is sent.
So the caller waits for the end of the write: limit its duration. Only the refusal of an unknown caller is passed on after
the response. The creation, change and deletion of tables over JDBC follow this rule.

**Failure.** An extension that is missing, incompatible or in error at startup is left out and the log gives the reason.
The member still starts, with its data and its computations. The API then refuses every caller without a token of the
server: keep `LEGIO_HTTP_TOKEN` as an emergency access. Only a badly written `LEGIO_EXTENSIONS` list stops the server.

| Situation | Member | API |
|---|---|---|
| Extension installed, not named | Starts | Unchanged |
| Extension named, started | Starts | Tokens of the server, then sign-in of the extension |
| Extension named, left out | Starts | Tokens of the server only. Without a token: 401, except `/health`. JDBC: `LEGIO_JDBC_READERS` accounts only |
| Error during a sign-in or the check of a right | Continues | This request is refused |
| Error while writing the audit | Continues | Unchanged, error in the log. The audit of the server keeps the line |

**Data access and computations.** An extension can provide an optional receiver through
`ServerExtension.operationAudit()`. It receives the HTTP and JDBC data requests (`data.*`) and the HTTP computation requests
(`compute.*`), refusals included. The action names are predefined and exclude the names of the resources,
the keys, the values and the arguments. The actor, the source address, the member and the HTTP code stay visible.
The operations fill neither the history of `/cluster/audit` nor its administration log.

The server calls the receiver on the thread of the request. A slow write therefore increases the latency.
The result describes the HTTP response of the contacted member. A 2xx code means an accepted request, a 4xx
a refusal (including 404 and 409). An accepted submission does not guarantee that the computation succeeds.
The internal Java calls and the steps run by the other members produce no additional HTTP line.

**Executions of finite tasks.** An extension can separately provide
`ServerExtension.executionAudit()`. This optional callback is empty by default. A member without a compute service
keeps the other functions of the extension. On each member that confirms a transition of `ClusterJobs`,
the callback receives an `AdminAction` and an opaque execution UUID. A recovery keeps this UUID. Reusing
the name of a task after its removal creates a new execution.

The member that accepts the task reports `submitted`. The one that confirms the outcome reports `succeeded`,
`failed` or `cancelled`. A removal before the outcome is known gives `unknown`. On a single member,
the submission comes before its outcome. On several members, the observations can arrive out of order,
be repeated or be missing after a failure. Install the receiver on each member, match the observations
by UUID and deduplicate by (UUID, result) pair. No automatic replay is provided.

The action is `compute.execution`. It carries the observation time, the UUID of the observing member, its
generation, the result, an empty source, the actor `cluster` and the status zero. No business identifier,
argument, application result, error message or token is passed on. The HTTP refusals stay in
`operationAudit()`. The callback can be concurrent and must return quickly. An exception
in one receiver changes neither the outcome of the task nor the notification of the other receivers.

**Write your own.** Implement `ServerExtension` and its `Provider` (package `io.fginc.legio.server.spi`), then declare the
provider in `META-INF/services`.
[`BadgeExtension`](../legio-examples/src/main/java/io/fginc/legio/examples/security/BadgeExtension.java) is a complete
example to copy, tried by the `server-extension` demo. Your tests extend `ServerExtensionContract`, published with
the test fixtures of this module:

```kotlin
dependencies {
    compileOnly("io.fginc.legio:legio-server:$legioVersion")
    testImplementation(testFixtures("io.fginc.legio:legio-server:$legioVersion"))
}
```

`ServerExtension.CONTRACT` gives the version of the contracts. A server leaves out an extension compiled for another
version. An extension cannot yet add an HTTP route, nor sign a user in with a cookie.

#### JDBC and extensions

**Sign-in.** The Legio driver sends `user` and `password` as HTTP Basic with each request, following pages included.
A `LEGIO_JDBC_READERS` account is recognized first. Otherwise, each `SignIn` receives the request, with the
`Authorization: Basic …` header. An extension that reads only `Bearer` tokens therefore refuses the connections of the driver.
An unknown caller receives 401 (SQLState `28000`). JDBC applies [the HTTP limits](../docs/reference/security.md#security)
to both readers and extensions, with its own counters. The server responds with 429 during the delay.

The rights of `Access` apply to the table with the same name. They are read again on each request, following pages included.

| Right | Effect over JDBC |
|---|---|
| `map(name, false)` | See and read the table. Only the maps declared in `SqlMaps` appear, and the others with `--jdbc-discover` |
| `map(name, true)` | `CREATE TABLE`, `ALTER TABLE`, `INSERT`, `UPSERT`, `UPDATE`, `DELETE` |
| `operator()` | The two above on all the tables, plus `TRUNCATE` and `DROP`, like `clear` and `destroy` over HTTP |
| `metricsOnly()` | JDBC refused (403) |

`LEGIO_JDBC_TABLES` and `LEGIO_JDBC_WRITABLE_TABLES` open an anonymous access. The server refuses to start if an
extension also signs users in.

**Audit.** `operationAudit()` receives one line per operation, before the response is sent.

| Action | Operation |
|---|---|
| `data.sql.connect` | Opening of a connection, or refused credentials |
| `data.sql.metadata` | List of the tables, the columns or the keys |
| `data.sql.read` | `SELECT`. A single line, before the first page |
| `data.sql.write` | `INSERT`, `UPSERT`, `UPDATE`, `DELETE`. A whole batch gives a single line |
| `data.sql.ddl` | `CREATE TABLE`, `ALTER TABLE`, `DROP TABLE`, `TRUNCATE TABLE` |
| `data.sql.unknown` | Request refused without a recognized operation, for example an unsupported statement |

- `CREATE`, `ALTER` and `DROP` add a second line, `table.create`, `table.alter` or `table.drop`, in
  [`/cluster/audit`](../docs/guides/audit.md), its log and `audit()`. This is the case even without `operationAudit()`.
  An extension that writes both audits to the same journal therefore receives two lines.
- **Actor.** The JDBC account, `<extension>:<name>`, `anonymous` for local access or `unauthenticated`.
- **Result.** `refused` means that nothing changed: missing right, invalid statement or value, duplicate, conflict, limit.
  `error` covers the failures, the unknown outcomes and the batches interrupted after a first write. The HTTP code is 500 for every
  failed statement: read the result.
- **Target.** `AuditSink.recordWithTargets` gives the names of the tables. `AuditSink.record`, the only method known to the
  extensions written for 0.10.0, does not receive them. A refused statement names only the tables declared
  in `SqlMaps` that follow `FROM`, `JOIN`, `INTO`, `UPDATE` or `TABLE`.
- **Never passed on.** The SQL text, the values, the parameters and the error messages.
- **Without a line.** The successful preparation of a statement, the following pages, the closing and the connection tests
  `SELECT 1` and `SELECT 'keep alive'`. A read that fails or loses its right after the first page adds a line.
- **Failure.** As over HTTP, the caller waits for the end of the write and an exception goes only to the server log.
  A slow receiver holds one of the 32 slots of the service.

### Local log history

With `LEGIO_LOG_DIR`, each file keeps one previous generation (`.1`) of the same capacity.
The two generations of `legio-errors.log` share 80% of the budget for the WARN and ERROR lines and
the INFO lines about startup, shutdown and member changes. The 20% of `legio-recent.log`
receive all the levels emitted, alerts included. The rotations are independent.
When you reduce the budget, first move the files that are too large for the new
limit, otherwise the startup fails. Restrict access to the account of the server. The masking of common
patterns (tokens, passwords, credentials in a URL) does not guarantee the absence of secrets.

Successive identical WARN lines are summarized when the buffer is read, when the WARN changes,
at the first event after ten minutes or at shutdown. This reduction applies to the buffer and the files.
The asynchronous write can lose lines if the queue of 512 events is full or after
a disk error. The `X-Legio-Log-File-Drops` header gives the number of rejections and errors
since startup. The [console](../legio-console/README.md) can read the alerts kept
after a restart. A stopped member stays unreachable.

## See also

[Root README](../README.md) · [ARCHITECTURE.md](../docs/ARCHITECTURE.md) (web console, HTTP clients v1) ·
demos of [`legio-examples`](../legio-examples/README.md): `web-console`, `client-rights`, `client-v1`,
`nuntius`. Java client without dependencies: [`legio-nuntius`](../legio-nuntius/README.md).

## Queries and indexes

`GET /map-ops/{map}/query?where=cost%3E5&aggregate=sum%3Acost&group=town.id`
also accepts `select=__key,cost` instead of the aggregate. Without an aggregate, the response is a page:
1,000 rows by default (`?limit=`, at most 10,000) and at most 16 million characters, sorted
within the page; the `Legio-Next-Cursor` header names the next one (`?cursor=`), absent after the
last one. The server keeps only one page of entries at a time: a query on a map larger
than its memory no longer brings it down. The filter then applies entry by entry, without an index.
The CLI and the console follow the pages and display everything. The conditions follow the
[syntax of the console](../legio-cli/README.md#queries-and-indexes).
`GET /map-ops/{map}/indexes` lists the indexes. These two reads require the read right on the map.
On this last route, `PUT ?path=cost&type=sorted` and `DELETE ?path=cost` are reserved for the operator.
JSON by default, `format=text` for text. The indexes created live are volatile.

## Trees and transfers

The files are global resources protected by the operator token, like `/api/files`.
`GET /file-ops/trees` lists the trees. Under `/file-ops/`, use `GET ls|directory|cat|stat`,
`POST mkdir|mv`, `DELETE rm` or `PUT upload` with the parameters `tree`, `path` and, for `mv`,
`target`. The metadata reads use [the structured format](../clients/openapi.yaml) and the clients take care of the rendering. The body of the PUT is the raw stream, the response
gives the number of bytes. The binary read uses `GET /api/files/{tree}/download?path=...`.
The `Content-Length` header announces the size of the opened version, including for an empty file.
If the read of a block fails during the transfer, the connection is cut. Check the
size received before you publish the file, even with an HTTP 200 response.

## Network diagnosis

The [**Membres → Liaisons** (Members → Links)](../docs/reference/observability.md#web-console) tab of both consoles runs
`POST /api/network?peers=west,east` on demand. Give one to eight complete and
distinct identifiers of remote members that are `ALIVE` or `SUSPECT` in the local view. The server checks the whole
list before sending and uses the addresses of these members. An invalid list gives HTTP 400.
Only one series of tests is allowed at a time per console (HTTP 429 if it is busy).

Each target receives a single Legio ping, with the `LEGIO_PROBE_TIMEOUT_MS` timeout, without a relay
or a retry. The JSON response gives the source member (`localMember`, `generation`),
the start of the test in UTC (`started`) and a `peers` array. Each element contains `uuid`,
`generation` and `status` (`REACHABLE`, `TIMEOUT`, `MEMBER_CHANGED`, `NO_ACK` or `FAILED`).
For `REACHABLE`, `elapsedMicros` measures the time from the local call to the acknowledgment
of this target, in microseconds. The diagnosis changes neither the SWIM state nor the data.

The [**Membres → Flux** (Members → Flows)](../docs/guides/observatory-flux.md) tab uses the operator
routes `GET /api/observatory/link` and `POST /api/observatory/key` when the web
interface is enabled. The body of the POST contains three UTF-8 lines separated by LF, without a final LF,
for example `string\norders\nA-42`. Limit of 4,096 bytes, without a URL parameter.
The response contains `partition`, `replicas` (primary first) and `samples` (counters
of the members that answered). Each route accepts four requests per second and per
service, then returns HTTP 429. The server returns neither the key nor the value.

## Cluster administration

Global operator routes under `/cluster/`. `GET members|partitions|migrations|quorum|metrics`
answers in JSON, or in text with `?format=text`. `GET attribute?key=zone` and
`PUT attribute?key=zone&value=west` target the contacted node. The values are public.
`GET state` and `PUT state?value=ACTIVE` keep text by default and accept
`format=json`. The response gives the local state, the propagation is asynchronous.

## Jobs and applications

Under `/compute/`, the global routes `GET jobs|cron|services` and `GET status?id=...` return the
registrations and their state. The POSTs require an authenticated operator. `deploy?id=...` receives a trusted
JAR, limited to 4,096 entries and 16 MiB uncompressed. The classes run in the process
of the members. `submit|schedule|service` take `id`, `app`, `class` and, for `schedule`, `cron` in UTC.
`task` takes `app`, `class`, `target=all|member|key` and, depending on the target, `member` (UUID) or `map` and `key`.
`cancel?id=...` removes the job. JSON by default or `format=text`. The list and the removal of the applications
use the existing routes under `/applications`.

## State, backup and restore

`GET /cluster/persistence`, `POST /cluster/persistence/backup?name=nightly` and
`POST /cluster/persistence/restore?name=nightly` also accept `format=text`.
JSON stays the default HTTP response. The directory is that of the contacted server.
The CLI chooses text without `--json`. The operator authorizations are still required.

## Dataset jobs and stage tracking

[Follow the durable batches](../legio-batch/README.md#follow-a-batch-and-measure-the-risk) with `GET /api/observatory/batches`,
[understand the run of a workflow](../legio-workflow/README.md#understand-a-run) with `GET /api/observatory/workflows`, and
[follow the distributed tasks and their resources](../docs/guides/compute-history.md#follow-the-tasks-and-measure-their-resources) with `GET /api/observatory/compute` when the web interface is enabled.

[Find a computation and read a published result](../docs/guides/compute-history.md) from Observatory or with `GET /api/datasets/result?id=…`.

`POST /api/datasets/run?map=cities&action=count` or `action=distinct` waits for the result
and returns the fields `id` and `count`. `GET /api/datasets/jobs` accepts an optional
`id` filter and returns the progress per stage. For a single job response, the
`X-Legio-Job-State` header lets the client end the tracking. Both routes use
the operator rights and accept `format=text`. JSON by default.

## Continuous streams and CDC lag

In **Calculs → Flux continus** (Computations → Continuous streams) (`#streams`), the upper part shows the measurements of the **contacted member**.
`GET /api/observatory/streams` returns its UUID, its generation and `local` (`null` if the engine is disabled).
`subtasks` tells how many subtasks are active. The other counters add up the operations since
startup, all jobs together. The inputs and outputs concern the exchanges between subtasks. A source-to-sink
chain without an exchange can show zero even if it processes data. The same piece of data can also
be counted at several stages. The late elements that were dropped are counted separately. The backpressure (`backpressureMs`) adds up the milliseconds
spent waiting for downstream credit, simultaneous waits included. The variation between two measurements of the same member
and the same generation shows whether the wait keeps increasing.

To read the position of a named subscriber to a [map capture](../legio-stream-client/README.md#follow-the-changes-of-a-map), give the map,
the subscriber, the exact capacity of the capture and the partition number. The tracking stops when you leave the tab.
The API takes these four fields in UTF-8 separated by an LF line break, without a final LF (4,096 bytes in total).
The identifiers stay in the body of the request. Here is a read of partition 7 of the map `orders`.

```sh
printf 'orders\nfacturation\n10000\n7' | curl -sS -H "Authorization: Bearer $LEGIO_HTTP_TOKEN" \
  --data-binary @- http://127.0.0.1:8080/api/observatory/streams/cursor
```

The measurement covers **one logical partition of the cluster**. It uses `MapChangeSource.progress` without creating,
advancing or resetting a cursor. If the name is unknown, the next read starts from the last snapshot.
The result therefore proves neither that the subscriber exists nor that the capture is active. The positions of the checkpoints
of the jobs and the time lag of external sources stay outside this view.

* `available` indicates a lag `lagRecords = end - next` in records, markers included. The positions
  and the lag are decimal strings to keep the 64 bits.
* `expired` indicates that the next read is before the retained start (`oldest`). `discontinuity` indicates
  that it is beyond the exclusive end (`end`). In both cases, `lagRecords` is `null`.
* A missing capture, a different capacity or an unreachable position give HTTP 503. The lag is then
  unknown. The server limits the simultaneous reads to four per console (HTTP 429 beyond that).

## Temporary log levels

In the console, with the operator token (`LEGIO_TOKEN_FILE`):

```text
log
log debug partition --for 10m
log debug stream --member 442f0720
log reset
```

The level (`trace`, `debug`, `info`, `warn`, `error` or `off`) applies to one domain
(`cluster`, `partition`, `stream`, `dataset`, `network`, `map`, `compute`, `raft`).
Each server goes back to its initial configuration after 10 minutes by default
(from `1s` to `24h`, even after the console is closed), on a reset or on a restart.
A new setting for the same domain replaces the current duration.

Without a unique member prefix, the command targets all the visible members.
The console queries each HTTP API directly. For the other servers,
declare in `LEGIO_MAINTENANCE_SERVERS` the announced URLs that are allowed, separated
by commas (HTTPS, or HTTP on the loopback interface). Each line gives the member
and its generation, then the levels and remaining durations, or the cause of the failure:
`unsupported` (no API), `untrusted` (address not allowed), `unavailable`
(no response) or the HTTP status. Check the lines before you repeat a request.
The changes appear in `/cluster/audit` on each server contacted.

### Optional views in Observatory

The page accepts [trusted local modules](../docs/guides/observatory-views.md) through `LEGIO_OBSERVATORY_VIEWS`. No additional module is enabled by default.

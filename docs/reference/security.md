[Legio guides](../README.md) / [Reference](../REFERENCE.md) · [Français](security.fr.md)

<!-- Keep in sync with security.fr.md. -->

# Security and encryption

Encryption of values, then member authentication, TLS, HTTP tokens and rights.

## Encryption

In an embedded application, add [`io.fginc.legio:legio-crypto`](../../legio-crypto/README.md)
if you provide a `KeyProvider` or set `LEGIO_KEY_CURRENT`.

A map or a file tree can be encrypted **end to end**: each value is
sealed with AES-256-GCM in the JVM that writes it, before it goes on the network, and opened in the
JVM that reads it. The nodes that store it (backup copies, transfers, repairs) see only
ciphertext and never have the key: a `legio-server` that only stores needs neither the keys nor
the setting. The module uses the JDK (`javax.crypto`) with no third-party dependency.

```java
LegioConfig config = LegioConfig.builder()
        .keyProvider(KeyProvider.fromEnvironment())                       // LEGIO_KEY_<id>, LEGIO_KEY_CURRENT, LEGIO_HMAC_KEY
        .map("patients", MapConfig.builder().encrypted(true).build())
        .map("jetons-*", MapConfig.builder().encrypted(true).encryptKeys(false).build())
        .service(LegioFiles.SERVICE)
        .storagePolicy("coffre", FileTreeConfig.builder().encrypted(true).build())
        .build();
```

```bash
export LEGIO_KEY_K2026=$(openssl rand -base64 32)
export LEGIO_KEY_CURRENT=k2026
export LEGIO_HMAC_KEY=$(openssl rand -base64 32)
```

- **Keys** (`spi.KeyProvider`): environment variables (above), a PKCS12 keystore
  (`KeyProvider.fromKeyStore(chemin, motDePasse, "k2026")`: one secret key entry per
  identifier, plus the `hmac` entry; `keytool -genseckey -storetype PKCS12 -keyalg AES -keysize 256
  -alias k2026`), or `KeyProvider.builder()` for keys that the application obtains (Vault, KMS…), or
  your own implementation. The identifiers (letters, digits, `.`, `_`, `-`, 64 at most) are
  lowercased by the provided sources. A missing key, or a key of the wrong length, makes the node
  fail to start, with a message that names the variable or the identifier, never the key. Legio
  never logs or sends a key.
- **Rotation**: each encrypted value carries the identifier of its key. Add the new key,
  make it the current key, keep the old one: new writes take the new key and
  the old values stay readable. A value is re-encrypted only when it is rewritten.
  A JVM that lacks a key says so and names it. Change the current key well before
  2<sup>32</sup> writes (96-bit random nonce).
- **Map keys**: by default, the nodes store HMAC-SHA256(map name, key), identical on
  all JVMs, so placement and equality work; the original key travels encrypted with
  the value, and `keySet()`, `entrySet()`, iteration and its removal return the real keys. The
  HMAC key **never** rotates: changing it makes every key already written impossible to find.
  `encryptKeys(false)` leaves the keys in clear (`localKeySet()` then works, and each value is
  smaller).
- **Operations**: all those of `LegioMap`, including `putIfAbsent`, `replace(k, ancienne,
  nouvelle)`, `remove(k, v)`, `compute` and `merge`. Since the ciphertext is random, comparisons are
  made on the plaintext values in the calling JVM: it reads the stored value, compares it,
  then replaces **exactly those bytes** on the primary (compare-and-set); if another write
  got in between, it reads again. These operations stay atomic; they cost one more round
  trip. If the reply to the replacement is lost, they throw `UnknownOutcomeException` rather than
  return `false` for a replacement that may have been done.
- **Computation on the nodes**: refused, since the nodes do not have the key. `aggregate` and
  `submitToKeyOwner` on an encrypted map, `TaskContext.map` of an encrypted map and `localKeySet()`
  of a map with encrypted keys throw a `LegioException` that names the map. The refusal of
  `TaskContext.map` depends on the setting of the member that runs the task; on a member without
  this setting, reading an encrypted value fails anyway (“The stored value is encrypted”), and an
  encrypted key is not found there.
- **Files**: in an encrypted tree, each 4 MiB block, the metadata (size, dates)
  and the paths themselves (HMAC) are encrypted. Listing a directory, moving, streaming reads and
  `java.nio.file` work as before.
- **Expiration, eviction, statistics, `info()`**: unchanged, they do not read the values.
- **Every JVM that reads or writes the map** must have the same setting and the keys; a JVM
  with the setting that reads a value written in clear reports it too.

What is **not** hidden from the nodes: the names of the maps and of the trees, the number of entries,
files and blocks, the size of each value (that of the plaintext plus about 35 bytes) and of
each block, the TTLs, and
who reads or writes which entry (same key, same HMAC), and when. Encryption does not protect
either against a node that erases or replays an old value of the same key: it detects a value
that was modified, or moved to another key or another map, not a value replaced by an earlier
version.

Measured cost (a 210-byte order record in memory, a single node, so no network): 35 more bytes
per value (header, 12-byte nonce, 16-byte tag), 68 with encrypted keys
(32-byte HMAC and original key in the value); about 1 to 1.5 µs more per `set` or `get`,
and `merge` goes from 2 to 5–7 µs (one more round trip). On a real network, an operation costs
far more than the encryption.

## Security

To **authorize each node individually**, follow the [Trusted Nodes guide](../guides/trusted-nodes.md).
A single-use invitation and a manual approval give the member its certificate.
The administration console lets you isolate it, restore it or revoke it.
This optional mode requires an online authority. After ten seconds without renewal,
the members stop accepting exchanges between them.

**A cluster member can run code on the others**: that is the principle of tasks, of
entry processors on the primary and of deployed applications. Without a cluster secret or TLS, nothing
distinguishes a member from another host: **any host on the network that reaches the cluster port (5701)
can join the cluster, read and modify all the maps, and run code on the nodes.**

Hence the startup rule:

- **Without a secret or TLS, a node stays on its machine.** It listens on `127.0.0.1` and announces
  itself at that address; its multicast announcements do not leave the machine. `LegioNode.start()` works as is
  for several nodes on the same machine (demos, tests).
- **Without a secret, including with TLS alone**, the multicast announcements are not signed: any
  host on the local network can send some, and the node writes this as a warning at startup.
  Discovery keeps at most 16 addresses per host and 1,024 in total; the oldest makes way for
  the new one, and a real member, which announces itself every second, stays among the most recent. To
  authenticate the announcements, give the cluster a secret. Outside the loopback, the announced address
  must be the source IPv4 of the datagram.
  To announce a DNS name or another address, use `LEGIO_SEEDS` with multicast
  turned off. On the loopback, local announcements to a loopback address or
  `localhost` are still accepted, even if the system uses the network card for multicast.
- **Without a secret or TLS, a node that would listen, announce itself or look for a seed outside
  the loopback refuses to start** (`LEGIO_BIND_ADDRESS=0.0.0.0`, `LEGIO_PUBLIC_ADDRESS=10.0.0.5`,
  `LEGIO_SEEDS=node`…), with a message that says what to set.
- **With a secret or TLS**, it listens on all interfaces, as before.
- **`LEGIO_INSECURE=true`** (or `.insecure(true)`) lifts the refusal on a network where every host is
  trusted. The node then listens on all interfaces and writes a warning at startup:
  any host that reaches the port can run code.

The rule applies to the built-in TCP transport; a custom `TransportFactory` chooses by itself where
it listens. The HTTP API of `legio-server` follows its own rule:
it listens on `127.0.0.1` without HTTP access control, and on all interfaces with a token (below). See
[`LEGIO_HTTP_BIND_ADDRESS`](configuration.md#configuration).

For production, two independent protections, to give **to all the nodes** of the cluster:

- **mTLS between nodes** (`LEGIO_TLS_KEYSTORE`…, or `LegioConfig.builder().tls(TlsConfig…)`): every
  connection uses TLS 1.3 only, and each side presents a certificate that the other accepts
  (client certificate required). Two PKCS12 stores: the node’s store (private key and certificate
  chain) and the store of the cluster authority. A node in TLS refuses a peer in clear, and
  the reverse, with a log line that says what to fix.
- **Cluster secret** (`LEGIO_CLUSTER_SECRET`, or `.clusterSecret(…)`): when a connection
  opens, the two nodes prove that they hold it without sending it (HMAC-SHA256 challenge-response
  on two random nonces, one proof per direction, impossible to replay on another connection). A
  node with the wrong secret, or with no secret, is refused and does not join the cluster; it is logged
  once (warning), and the following attempts at debug level. The multicast announcements carry an HMAC
  tag (never the secret): those of a node with the wrong secret are ignored.

In all cases, a malformed message (an announced length larger than what it contains) is
refused before any allocation, and the index of the stores uses a seeded hash: keys chosen
to collide do not slow down the operations. A message between members is limited to
`LEGIO_MAX_MESSAGE_BYTES` (64 MiB by default): a frame announced as larger closes the connection
without being read, and a value, a task, a result or a CP command that is too large is refused with a
clear message.

A connection to the cluster port has 15 seconds in all to finish its handshake (three times the call timeout, which also
bounds each wait for the other side). A member handles up to 1,024 handshakes at once, of which 512 from one address. Past either limit, it
closes the oldest one to make room for the new one and logs a warning, at most once a minute. A handshake
takes a few milliseconds: a whole cluster, or hundreds of members behind one address, can start together.
Connections that have finished their handshake are not counted.

```bash
export LEGIO_TLS_KEYSTORE=/etc/legio/tls/node.p12 LEGIO_TLS_KEYSTORE_PASSWORD=…
export LEGIO_TLS_TRUSTSTORE=/etc/legio/tls/truststore.p12 LEGIO_TLS_TRUSTSTORE_PASSWORD=…
export LEGIO_CLUSTER_SECRET="$(openssl rand -base64 32)"   # the same everywhere
```

```java
LegioNode legio = LegioNode.start(LegioConfig.builder()
        .tls(TlsConfig.builder()
                .keyStore(Path.of("node.p12"), password)
                .trustStore(Path.of("truststore.p12"), password)
                .build())
        .clusterSecret(System.getenv("LEGIO_CLUSTER_SECRET"))
        .build());
```

**PEM files.** The server and the console include [`legio-pem`](../../legio-pem/README.md).
In an embedded application, add `runtimeOnly("io.fginc.legio:legio-pem:$version")`
with the same version as the core. For mTLS, give the three files that cert-manager produces
by default.

```bash
export LEGIO_TLS_CERTIFICATE=/etc/legio/tls/tls.crt LEGIO_TLS_PRIVATE_KEY=/etc/legio/tls/tls.key
export LEGIO_TLS_CA=/etc/legio/tls/ca.crt
```

In Java: `TlsConfig.builder().pem(certificat, clé, autorités)`. `tls.crt` contains the node’s certificate, then the
intermediate authorities; `ca.crt` can contain several authorities. The key is in PKCS#8, PKCS#1 (RSA) or SEC 1 (EC).
An encrypted PEM key is refused: use a PKCS12 store in that case. These variables are paths, with no `_FILE` form.
Giving a store and PEM files at the same time prevents startup. Members in PEM and in PKCS12 can form the same
cluster. For Kubernetes, see [the cert-manager example](../../charts/legio/README.md#cert-manager-certificates).

**Peer verification.** By default (`ca`), a certificate is accepted if it is signed by an
authority of the truststore, whatever names it carries: cluster
certificates rarely carry the address of each pod. Any holder of such a certificate
can then connect: **use an authority dedicated to the cluster**, never a public authority
nor the authority of the whole company, and add the cluster secret (a stolen certificate is no longer enough).
`hostname` also requires that the certificate of a called node names the address it announces
(`LEGIO_PUBLIC_ADDRESS`, as a DNS name or an IP); the node that accepts a connection checks only the
chain, since the caller’s address proves nothing. In Kubernetes, the chart then announces each pod
by its DNS name `<pod>.<service headless>.<namespace>.svc.<domain>`, which a wildcard certificate
covers.

> **Secret without TLS: authenticated, not encrypted.** Without TLS, the secret prevents a foreign node from
> joining the cluster, but **all the traffic stays in clear**: anyone on the network path
> reads it, and can slip messages into it once the connection is open, and so run code on the
> node. The node recalls it at startup with a warning: add TLS as soon as the network
> is not safe. An intruder who connects also sees one proof per connection, from which
> a short secret can be guessed offline: hence the minimum of 16 characters, and a random secret.

**Java deserialization: allowlist.** The tasks, entry processors, queries and errors
sent between nodes, and the values written with Java serialization, are read only if each of
their classes is allowed: the exported packages of `java.base`, the classes of Legio
(`io.fginc.legio.**`), those of the [deployed applications](compute.md#distributed-computation), the types given to
`registerType` or `typeSerializer`, and the list `LEGIO_JAVA_SERIALIZATION_ALLOW`
(`.javaSerializationAllow("com.acme.**")`). Any other class is refused before it is created, with
an error that names it: a library present on the class path cannot be used to run
code through forged bytes. An application whose tasks (lambdas included) or serializable
values are in its own packages adds them, the same list on all the nodes:

```bash
export LEGIO_JAVA_SERIALIZATION_ALLOW=com.acme.**
```

Allow your packages, never a whole library. Reading also refuses an array that
announces more elements than the stream has bytes, and more than 256 levels of nested objects: a few
bytes cannot claim gigabytes. These bounds do not prevent every costly graph (nested
sets that share their elements): read only trusted bytes. A JVM
filter (`jdk.serialFilter`) applies in addition. The tasks of a host that is not in the member view are refused;
without a secret or TLS, this identity is only declared: only the secret proves who connects.

**HTTP API of `legio-server`.** It switches to HTTPS (TLS 1.3) as soon as the nodes are in TLS, with the
same certificate, or another one (`LEGIO_HTTP_TLS_KEYSTORE`, or `LEGIO_HTTP_TLS_CERTIFICATE` and `LEGIO_HTTP_TLS_PRIVATE_KEY` in PEM) signed by an authority that its clients
know; `LEGIO_HTTP_TLS=false` leaves it in HTTP. The presence of `LEGIO_HTTP_TOKEN` or of `LEGIO_HTTP_CLIENTS` requires
`Authorization: Bearer <token>` (compared in constant time, otherwise 401) on all routes except
`/health/live`, `/health/ready` and `/health/safe/…`, left open for the probes. A token
has at least 16 characters (the server refuses to start otherwise). Draw it at random (`openssl rand -hex 32`). A token
variable or its file that is present but empty also stops the server, instead of serving the API without a
token. Before any authentication, a request must arrive in full within
`LEGIO_HTTP_REQUEST_TIMEOUT` seconds and the server keeps at most `LEGIO_HTTP_MAX_CONNECTIONS`
connections: connections left half-open can no longer exhaust the descriptors of the process,
which are shared with the cluster port. `LEGIO_HTTP_PROBE_PORT` serves the probes on a port with connections
of its own, in plain HTTP and without a token: leave it to the orchestrator.

**Repeated sign-in failures.** After ten consecutive 401 responses from one peer, the server
returns [429](https://www.rfc-editor.org/rfc/rfc6585#section-4) before checking credentials on
any protected route. Wait the number of seconds in `Retry-After` before trying again. The delay
starts at one second and doubles on each further 401, up to 30 seconds. A 429 does not extend it.
Successful authentication (even when access then returns 403) or one minute without a new 401
resets the count. Health probes stay open.

Each server tracks up to 4,096 IPv4 addresses or IPv6 /64 prefixes, evicting the oldest failure first.
While the last second contains at least 64 failures across all sources, all protected routes return
429, even for a valid token. A successful sign-in only resets its own source counter.
The address comes from the connection. Clients behind the same proxy share the delay, even
with a valid token. Apply per-client limits at the proxy too. Forwarded headers do not change
the address used by Legio.

**Without a token**, the API has no access control and listens on `127.0.0.1` only. If
`LEGIO_HTTP_BIND_ADDRESS` opens it to other machines, any host that reaches the port reads and modifies
the data, and the server writes a warning at startup. It still refuses what a browser
could relay for another site: a `Host` that does not name the server (IP address,
`localhost`, its names, or `LEGIO_HTTP_ALLOWED_HOSTS`), a write whose `Origin` is another
site, and the administration writes that come from another machine (state, attributes, persistence,
application removal) or are relayed by a reverse proxy (`Forwarded`, `X-Forwarded-For`,
`X-Real-IP`). A relay without a header, such as `kubectl port-forward`, passes for a local call. See [legio-server](../../legio-server/README.md#without-a-token).

```bash
curl --cacert ca.pem -H "Authorization: Bearer $LEGIO_HTTP_TOKEN" https://node-1:8080/members
```

**Rights of HTTP clients.** Configure the same identities on all the servers and use
HTTPS. The tokens are secrets that are independent of the cluster secret. Example configuration
with two random tokens (keep them in your secret manager):

```bash
lecteur=$(openssl rand -hex 32)
vendeur=$(openssl rand -hex 32)
export LEGIO_HTTP_CLIENTS="lecteur:$lecteur:read=prix
vendeur:$vendeur:rw=prix,read=produits"
```

- One line per ASCII identity (letters, digits, dot, hyphen, underscore). `operator` is
  reserved, as are the audit names `anonymous`, `unauthenticated` and `audit`. The tokens are unique, in visible ASCII with no colon or spaces. The server
  refuses an empty list, a duplicate or an invalid rule at startup.
- Map names are exact and case-sensitive, with no comma, asterisk or spaces
  at either end. The prefix `__legio` is reserved. `read` allows reads, listing
  the entries and statistics; a read never creates a queue or a topic. `rw` adds modifications and deletions, which can
  return the previous value. Any other access is refused with HTTP 403.
- `batch-read` and `batch-control` apply to the exact identifier of a
  [detached batch](../../legio-batch/README.md#control-from-another-jvm). Control includes reading.
  These rights open no map.
- `workflow` lets a client check, submit and follow the [workflows described in a file](../guides/workflow-files.md),
  and opens no other route. **It still gives wide access to the data**: a file can read and write everything the servers
  open to workflows, that is the `LEGIO_WORKFLOW_FILES` directory, the `LEGIO_WORKFLOW_DATABASE_…` databases and
  **all the maps of the application, except the encrypted ones**, even if the line holds no `read` or `rw`. This right does not exist before 0.11.0: an older server stops at startup.
- `/api/maps` filters the names according to the identity. The optional operator token `LEGIO_HTTP_TOKEN`
  also gives access to the global routes, to the files and to the web console. Without the two
  variables, the server keeps working without access control.
- Use `Nuntius.connect(uri, jeton)` from Java. The demo `./gradlew demo -Pdemo=client-rights`
  shows an allowed read, then a refused write. Restart the servers to change
  the rights. These checks apply to HTTP clients; the cluster members are trusted.

**JDBC.** The [JDBC service](../../legio-server/README.md#jdbc), off by default, listens on its own port and
checks the caller of each request.

- It recognizes its `LEGIO_JDBC_READERS` accounts first, then the users that an
  [extension](../../legio-server/README.md#jdbc-and-extensions) signs in, with the same rights on maps as over HTTP. The HTTP
  tokens do not open JDBC.
- With such an extension, anonymous local access is refused. If it is left out at startup, only the JDBC accounts
  still get in.
- The operation audit of an extension also covers JDBC: connections, reads, writes, schema changes and
  refusals, with the actor and the result. It never holds the SQL text or the values.
- JDBC uses the same delays as HTTP with separate counters shared by named readers and extensions.
  JDBC over HTTPS requires TLS 1.3. The audit names `anonymous`, `unauthenticated` and `audit`
  are also reserved for JDBC readers.

**Metrics only.** `metrics` lets a client read `GET /metrics` on each server, and nothing else: neither
maps, nor files, nor logs, nor cluster views, nor administration (403 everywhere outside `/health`).

```bash
prometheus=$(openssl rand -hex 32)
export LEGIO_HTTP_CLIENTS="prometheus:$prometheus:metrics"
```

- On the same line as `read`, `rw` or a batch right (`read=prix,metrics`), it adds to them. The operator token
  still reads the metrics, and the clients without this right are still refused there.
- Like any other client, it makes a token mandatory on the whole API. Declared alone, it leaves no
  operator: set `LEGIO_HTTP_TOKEN` too for the web console and the administration, and give a token to the
  applications that had none.
- Servers before 0.10.0 refuse this rule and stop at startup: upgrade them all before adding it.
- A server extension grants it with `Access.metrics()`. Its caller is then confined to the metrics, unless
  `metricsOnly()` returns `false`.
- **Rotation.** The credentials, even in a file (`LEGIO_HTTP_CLIENTS_FILE`), are read at startup only. Add
  a second line with another name and another token, restart the servers one by one, give the new token
  to Prometheus, then remove the old line and restart again. **Withdrawal** follows the same rule: an old
  token stays accepted by each server until its restart.

[Prometheus configuration](../guides/metrics-grafana.md#allow-prometheus-to-read-the-metrics).

The Helm chart mounts the stores and the secrets from existing Kubernetes Secrets (values
`security.*`, see [its README](../../charts/legio/README.md#security)). Demo:
`./gradlew demo -Pdemo=secure-cluster`.

Measured cost (2 nodes on the loopback, `put` of 100 bytes with a synchronous copy, median of
5 runs, a shared machine under heavy load): a new connection costs about 0.5 ms in clear and
2.5 to 3.5 ms in TLS (once per peer, then at each renewal of the link, at most once an hour unless the certificate changes); the secret adds nothing
after the opening. Per operation, `put` ≈ 280 µs in clear against 255 to 305 µs with TLS and/or the secret
(p50 medians and mean), remote `get` ≈ 75 to 110 µs in all modes: the gap due to
encryption (AES-GCM, a few µs per frame) stays below the measurement noise of this machine.

### Renew the certificates

Replace the PKCS12 store, or the PEM files, on each member: **no restart is needed**. Each member
re-reads its stores every minute (`LEGIO_TLS_RELOAD_INTERVAL_MS`) and compares their content, which
also works with a Kubernetes Secret or a network disk. The HTTPS API of `legio-server` follows
in the same way. Write the new file next to the old one, then rename it:

```bash
cp node-2027.p12 /etc/legio/tls/node.p12.new && mv -f /etc/legio/tls/node.p12.new /etc/legio/tls/node.p12
curl --cacert ca.pem -X POST -H "Authorization: Bearer $LEGIO_HTTP_TOKEN" https://node-1:8080/cluster/tls   # optional: right away
```

In Java, `legio.reloadTls()` re-reads the stores without waiting, and `legio.reloadTls(TlsConfig)` provides
other ones: for an application that does not receive its certificates through files, or to change the
password. `legio.followTls(TlsConfig)` gives a server of the application an `SSLContext` that follows its stores.
A custom `TransportFactory` that uses its own `SSLContext` is not affected.

**Open connections.** A new connection, incoming or outgoing, takes the new certificate as soon as the
reload is done. The member then renews, one by one, the links that it opened: the new one opens
first, then the old one takes no more requests and closes after the last expected reply. No request is
cut or replayed. The links opened by the other members are renewed by them, at the latest one hour after
they were opened. **An old certificate can therefore stay in service for a little more than an hour**
after the reload of the last member, plus the duration of a request still in progress. To finish right away,
call `POST /cluster/tls` a second time on each member once all of them have reloaded. If a peer refuses the new
certificate, the old link stays open and the refusal is logged. Open HTTPS connections keep their
certificate until they close.

**Replacement refused.** A store that is unreadable or half written, a wrong password, a key that does not
match the certificate, a certificate that is expired or not yet valid, or that the member’s truststore
does not accept: the member keeps the certificate in service, writes this once in the log (without the password) and
tries again at each re-read. `legio_tls_reload_failing` is then 1 and `GET /cluster/tls` gives the reason.
All the files are read together: a replacement in progress never gives a mix of old and new.
PEM files copied one by one are refused until the key matches the certificate. At startup, a key
that does not match the certificate stops the member; a certificate that is expired or not accepted does not stop it.
The password is read at startup: keep the same one. In `hostname` mode, the address named by the new certificate is
not checked here; the other members are the ones that refuse it.

**Expiry.** `legio_tls_certificate_expiry_timestamp_seconds` gives the date of the certificate in service
([metrics](../../legio-metrics/README.md#monitor-the-certificates)). The log warns in the last fifth of the
validity period (30 days at most), in the last twentieth (7 days at most), then at expiry.

**Changing the authority.** Finish each step on **all** the members before the next one. A member can
restart between two steps.

1. Truststore with the old **and** the new authority.
2. Keystore with a certificate from the new authority.
3. Truststore with the new authority alone. A member whose certificate still comes from the old one refuses this step.

In PEM, the truststore is `ca.crt`, and the keystore is `tls.crt` and `tls.key`.
If a single store serves both roles, it must contain both authorities at steps 1 and 2.

**Compromised key.** The reload is not enough: the old certificate stays valid for the authority, and the
connections already opened by whoever holds the key are not cut. Change the authority with the three steps
above, without waiting between them thanks to `POST /cluster/tls`, then **do a rolling restart of the members**: a restart closes
all of a member’s connections, and the stolen key can no longer open any. If the cluster secret may have leaked too,
it can only be changed by stopping the whole cluster.

With [Trusted Nodes](../guides/trusted-nodes.md), the certificate is the identity approved by the authority of the
profile: it is not reloaded, and a new identity is obtained by invitation.

### Assess a banking deployment

Start with synthetic data on an isolated network. Record the version and the following evidence
before deciding which data the cluster may handle.

| Control | Evidence to collect |
| --- | --- |
| Access | Check [member approval and revocation](../guides/trusted-nodes.md), mTLS between members and HTTPS for clients. Separate operator, application and monitoring credentials. Replace a token on every server and verify the old token is refused everywhere. |
| Storage | Include journals, snapshots, temporary files and backups in the encrypted storage inventory. Rehearse [restoration](../guides/persistence.md) after rotating keys. Map value encryption covers only the selected data. |
| Audit | Forward the [administration log](../guides/audit.md) off each member. Retrieve a refused change and its identity after a restart. Check retention and who can alter the archive. |
| Distribution | Record the origin and digest of each archive. Require a verified publisher signature if your policy calls for one. |
| Recovery | Measure data loss and time to restore in a separate environment. Zone placement alone gives no guarantee of replication between independent sites. |

Track [OIDC](https://github.com/fg1nc/legio/issues/33) and [encryption at rest, key rotation
and artifact signing](https://github.com/fg1nc/legio/issues/20) separately. These roadmap items
cannot serve as evidence for a 0.11 deployment. If a required control has no verified equivalent,
keep the workload out of production.

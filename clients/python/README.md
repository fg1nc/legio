<!-- Keep in sync with README.fr.md. -->

# Legio Client

[Français](README.fr.md)

Two synchronous clients for a Legio server reachable over HTTP or HTTPS.
Python 3.10 or later is enough on the client side. There are no runtime dependencies.

- **Nuntius** offers the operations of the Java client, with Python names in `snake_case`.
- **Legio** uses the versioned HTTP v1 protocol for string maps.

## Installation

In a virtual environment, run `python -m pip install ./clients/python` from
the root of the repository. You can also download the wheel of a GitHub release and install it
with `python -m pip install path/to/file.whl`. Check the installed version with `python -m pip show legio-client`.

## Nuntius

On a demo server and with the `rw=cities` right, this example creates an entry
if it is absent, reads its value, then removes only the key created by the example.

```python
import os
from uuid import uuid4
from legio_client import Nuntius

with Nuntius(os.environ["LEGIO_URL"], token=os.environ["LEGIO_HTTP_TOKEN"]) as client:
    cities = client.map("cities", consistency="AVAILABLE")
    key = str(uuid4())
    if cities.put_if_absent(key, "Paris"):
        print(cities.get(key))     # Paris
        print(cities.remove(key))  # Paris
        print(cities.get(key))     # None
```

The methods follow the Java client in `snake_case`. The services return Python values.
`client.reports()` groups the detailed documents of the server. For example,
`client.reports().info("TEXT")` returns the table and `client.reports().info("JSON")` returns the JSON string.
To work with the data directly, prefer `client.observe().info()`.

```python
import os
from legio_client import Nuntius

with Nuntius(os.environ["LEGIO_URL"], token=os.environ["LEGIO_HTTP_TOKEN"]) as client:
    travaux = client.queue("jobs", 32)
    if travaux.offer("batch 42"):
        print(travaux.poll(wait_millis=500))
    print(client.counter("lots").increment_and_get())
    vue = client.observe().info()
    print(vue.state, vue.local().uuid)
    for ligne in client.observe().page("cities", filter="fr", limit=20).rows:
        print(ligne.key, ligne.value)
```

| Area | Methods |
| --- | --- |
| Maps | `map`, `replicated_map` |
| On a partitioned map | `name`, `get`, `put`, `remove`, `contains_key`, `put_if_absent`, `set_ttl`, `replace`, `size`, `put_all`, `get_all`, `remove_all`, `execute_on_entries`, `page`, `clear`, `add_entry_listener`, `follow`, `evict`, `evict_all`, `put_transient`, `flush`, `load_all` |
| On a replicated map | `name`, `get`, `put`, `remove`, `contains_key`, `size`, `clear`, `add_entry_listener` |
| Counters and sets | `counter(name)` with `get`, `add_and_get`, `increment_and_get`, `decrement_and_get`, `subtract_and_get`, `get_and_add`, `get_and_increment`, `get_and_decrement`, `get_and_subtract`, `session`, `crdt_set(name)` with `add`, `remove`, `contains`, `size`, `values`, `add_item_listener`, and `next_id()` |
| Several values per key | `multi_map(name)` with `name`, `add`, `values`, `count`, `remove`, `remove_all` |
| Atomic reference | `atomic_reference(name, codec)` with `get`, `set`, `get_and_set`, `compare_and_set` |
| Countdown latch | `count_down_latch(name)` with `try_set_count`, `count_down`, `get_count`, `wait` |
| Objects of the cluster | `objects()` with `list`, `statistics`, `destroy` |
| Queues and events | `queue(name, capacity)` with `offer`, `peek`, `poll`, `size`, `add_item_listener` and `topic(name, capacity)` with `publish`, `publish_all`, `publish_async`, `publish_all_async`, `subscribe`, `add_message_listener`, and `watch` |
| Ring buffer | `ring_buffer(name, capacity)` with `name`, `capacity`, `add`, `read`, `read_one`, `bounds` |
| Ordered list | `list(name)` with `name`, `add`, `insert`, `get`, `set`, `remove`, `size`, `page` |
| Observation | `observe()` with `info`, `cluster_info`, `jvm_info`, `maintenance_status`, `persistence`, `route`, `stats`, `indexes`, `map_names`, `maps`, `page` |
| Administration | `admin()` with `deploy`, `set_cluster_state`, `set_attribute`, `backup_maps`, `restore_maps`, `accept_data_loss`, `load_all`, `change_index`, `preview_maintenance`, `start_maintenance`, `resume_member`, `shutdown_after_maintenance` |
| Cluster reports | `reports()` with `info`, `cluster`, `attribute`, `persistence`, `maintenance`, `restart`, `datasets`, `outcome` |
| YAML workflows | `workflows()` with `check`, `submit`, `status` |
| Files | `file_trees()`, `files(tree)` with `list`, `directory`, `stat`, `preview`, `create_directories`, `move`, `delete`, `upload`, `download` |
| Compute | `compute`, `open_session` |
| Operations of the server | `capabilities` |
| End of session | `close` or a `with` block |

On the map view, `put` and `remove(key)` return the previous value or `None`.
An empty string stays an empty string. With `put(key, value, ttl_millis=0)`,
the entry does not expire. If you omit this parameter, the setting of the map applies.
Conditional writes and the lifetime (`ttl_millis`) concern partitioned maps.
`put_if_absent(key, value, ttl_millis)` inserts with a lifetime. A value already present keeps its own.
A server older than 0.10.0 does not know this operation: the call raises `UnsupportedCapability` and nothing
is written. To know beforehand, look for `MAP_PUT_IF_ABSENT_TTL` in `client.capabilities()`.
With `max_idle_millis`, `put` and `put_if_absent` also set the idle time allowed for this entry. Give both
durations: the entry expires at the first one reached, and 0 disables either one. `set_ttl(key, ttl_millis)` changes the
lifetime without sending the value, returns `False` if the entry is absent or expired, and 0 removes the expiration.
These operations require `MAP_MAX_IDLE` and `MAP_SET_TTL` from the server, with the same exception if it does not have them.
`remove_all(where="this = 'closed'")` and `execute_on_entries(Processor("SET", "closed"), "this = 'paid'")` act on
the entries that match a predicate, found by the server, and return their number. They require the rights of the
operator, as well as `MAP_REMOVE_ALL_PREDICATE` and `MAP_EXECUTE_ON_ENTRIES`. Each entry changes atomically,
the whole does not: after a 503 error or a lost connection, a part may have been done and nothing is returned.

For a map placed in front of a database, `evict(key)` and `evict_all()` free the memory without deleting anything
from the database, `put_transient(key, value, ttl_millis)` writes a value that the database does not receive,
`load_all(keys, replace_existing)` reads up to 64 keys from the database and `flush()` sends it the pending writes.
A refused `flush()` raises `LegioError`: the writes that were not stored stay pending. `evict_all` and `flush` require
the operator token. The server must have `MAP_EVICT`, `MAP_PUT_TRANSIENT`, `MAP_LOAD_KEYS` and `MAP_FLUSH`.

Likewise, `offer(value, wait_millis)` on a queue requires `QUEUE_OFFER_WAIT`, `contains` and `size` on a set
require `SET_CONTAINS` and `SET_SIZE`, and `publish_all` on a topic requires `TOPIC_PUBLISH_ALL`. The wait of a queue goes from 0 to 300,000 ms.
`counter(name).session()` always reads its own changes and does not go back when the client changes server.
It requires `COUNTER_SESSION`. If no reachable server has seen as much, it raises `StaleReplica` without changing anything.
`restart()` starts again from the copy it finds, without touching the total. A counter always returns the
[total of one copy](../../docs/reference/services.md#counters-and-sessions), never that of the cluster.
`multi_map(name)` associates several distinct values with a key, in the order they were added. `add` returns `False`
if the value is already there and raises `LegioError` 409 if the key is full: 10,000 values or 1 MiB of text.
`multi_map` requires the `MULTIMAP` capability, with the same exception on a server older than 0.10.0.
See [its guarantees](../../docs/reference/multimap.md).
`ring_buffer(name, capacity)` keeps the latest elements and returns them by sequence number. `read(position, limit)`
returns a batch whose `next` is the following position, and raises `SequenceGone` if elements are missing at this position.
It requires the `RINGBUFFER` capability. See [its guarantees](../../docs/reference/ring-buffer.md).
`list(name)` keeps elements in order, duplicates included. `insert(index, element)` shifts the following ones and `page(cursor, limit)`
returns elements and `next`, the cursor of the next page, `None` at the end. `LegioError` 416 reports an index that the list does not have,
409 a full list or, for `page`, elements that have moved: start again from the first page.
It requires the `LIST` capability. See [its guarantees](../../docs/reference/list.md).
An empty queue returns `None` for `peek()` and `poll()`. A network interruption can leave
the outcome of a write uncertain. The client does not send it again automatically.

An atomic reference keeps a single value, `None` as long as nothing is written, on the CP members of the
cluster. It requires the operator token. `compare_and_set(expected, update)` compares the encoded bytes:
all the users of a reference share a deterministic codec. The encoded value fits in 64 KiB.
A failed write may have been applied, once, unless `error.code` is `nothing_changed`. Read the
value again before you retry. A server without `ATOMIC_REFERENCE` raises `UnsupportedCapability`.

```python
import os
from legio_client import Nuntius

with Nuntius(os.environ["LEGIO_URL"], token=os.environ["LEGIO_HTTP_TOKEN"]) as client:
    actif = client.atomic_reference("tarif-actif")
    print(actif.compare_and_set(None, "2026-12"))  # True for a single caller
    print(actif.get())
```

A countdown latch keeps a number on the CP members of the cluster and releases everyone who waits
when it reaches zero. It requires the operator token. Set this number with `try_set_count` before you wait:
otherwise it is zero and `wait` returns `True` at once. `wait(timeout_millis)`, the equivalent of `await` in Java,
goes from 0 to 300,000 ms and returns `False` once this time has passed. A failed `count_down` may have counted, once,
unless `error.code` is `nothing_changed`: do not replay it, it would count for someone else.
A server without `COUNT_DOWN_LATCH` raises `UnsupportedCapability`.
See [its guarantees](../../docs/reference/cluster.md#count-down-latches).

```python
with Nuntius(os.environ["LEGIO_URL"], token=os.environ["LEGIO_HTTP_TOKEN"]) as client:
    chargement = client.count_down_latch("chargement-2026-12-31")
    chargement.try_set_count(3)  # before the three tasks start
    # each task, once, at the end of its work:
    chargement.count_down()
    # whoever needs the three results:
    if not chargement.wait(timeout_millis=300_000):
        print("a task is late")
```

`objects()` lists, measures and destroys the objects of any type, with the operator token. `list(type)` gives an
inventory whose `complete` is `False` if a part of the cluster did not answer. `statistics(type, name)`
separates the measurements of the cluster from those of the only member that answers. `destroy(type, name)` applies to the exact
name, is final and can be called again. It raises a 409 error if a lock or permits are held,
or if a countdown latch is not at zero.
See [what becomes of a destroyed object](../../docs/reference/objects.md).

```python
import os
from legio_client import Nuntius

with Nuntius(os.environ["LEGIO_URL"], token=os.environ["LEGIO_HTTP_TOKEN"]) as client:
    objets = client.objects()
    for objet in objets.list("queue").objects:
        print(objet.name, objets.statistics("queue", objet.name).cluster["elements"])
    print(objets.destroy("queue", "essai"))  # True if the queue contained something
```

For a maintenance operation, use the target returned by `vue.local()`.
It identifies the member and the generation of the process. The server checks the rights.

```python
with client.topic("actu", 128).subscribe(cursor=-1) as flux:
    evenement = flux.poll()
    if evenement is not None:
        print(evenement.kind, evenement.value, evenement.cursor)
```

Use this block while the client is open. `watch("cities", "FR")` and `subscribe()`
return a stream that you must close. `poll()` can return `None` during a period without messages.
The cursor of a topic designates the next expected message. The `LOST` type indicates a loss.
After a lost connection, the stream resumes from the last complete frame. A 401 or 403 refusal stops it from resuming.

`add_entry_listener` calls a function for each change of a map, of a key or of the entries of a
`where` predicate, filtered by the members that hold the entries:

```python
def change(evenement):
    print(evenement.kind, evenement.key, evenement.old_value, evenement.value)

villes = client.map("cities")
with villes.add_entry_listener(change, "FR", on_lost=lambda partition, nombre: relire()):
    attendre()
villes.add_entry_listener(change, where="this = 'Paris'", include_value=False).close()
```

The functions are called one at a time, on a thread of the registration. `on_lost` reports a certain or possible
loss, also after a reconnection (`-1` if the number is unknown): read the followed entries again. `on_end` receives
the final refusal of the server, for example a withdrawn token. Without `MAP_ENTRY_LISTENER` in `client.capabilities()`,
the call raises `UnsupportedCapability`. See [the rules of the predicate](../../docs/reference/maps.md#one-key-or-a-predicate).

The same method exists on a replicated map, with `REPLICATED_ENTRY_LISTENER`: it follows the copy of the server
it is connected to. A queue and a set have `add_item_listener`, with `QUEUE_ITEM_LISTENER` and `SET_ITEM_LISTENER`.
The function receives an `ItemEvent`: `kind` is `ADDED` or `REMOVED`, `value` is the element. Here, `on_lost` receives
only the number. Listening to a queue takes nothing from it:

```python
with client.queue("travaux", 1000).add_item_listener(lambda e: print(e.kind, e.value)):
    attendre()
```

See [what these events guarantee](../../docs/reference/services.md#listen-to-a-queue-or-a-set).

`follow` gives the entries that match a predicate, then each of their changes. Keep them by partition:

```python
gardees, en_doute = {}, {}

def entree(partition, cle, valeur):
    gardees.setdefault(partition, {})[cle] = valeur

def sortie(partition, cle):
    for entrees in (gardees, en_doute):
        entrees.get(partition, {}).pop(cle, None)

def perimee(partition):  # -1: all of them; read again afterwards
    for p in list(gardees) if partition < 0 else [partition]:
        en_doute[p] = en_doute.get(p, {}) | gardees.pop(p, {})

def chargee(partition, restantes):
    en_doute.pop(partition, None)  # what was not given again no longer matches the predicate
    if restantes == 0:
        print("up to date")

with client.map("orders").follow(
    "this = 'late'", on_entry=entree, on_removed=sortie, on_stale=perimee, on_loaded=chargee
):
    attendre()
```

After a lost connection, `on_stale(-1)` is called, then everything is given again. Without `MAP_FOLLOW` in `client.capabilities()`, the call
raises `UnsupportedCapability`. See [the limits](../../docs/reference/maps.md#query-cache).

`add_message_listener` calls a function for each message, in the order of the sequences, on a thread of
the registration:

```python
def lire(message):
    print(message.sequence, message.value)
    client.map("lecture").put("actu", str(message.cursor))  # where to resume after the program stops

actu = client.topic("actu", 128)
with actu.add_message_listener(lire, on_lost=lambda curseur, nombre: print("missing:", nombre)):
    envoi = actu.publish_async("hello")
    actu.publish_all_async(["one", "two"])
    print(envoi.result(timeout=5))
    attendre()
```

Without a cursor, listening starts at the oldest retained message. An exception of the function goes to the
`legio_client` log and the next message arrives. `on_lost` gives the position after the gap and the number of messages overwritten
or unreadable, `-1` if this number is unknown. After a lost connection, listening resumes on a server that is ready, right after the last
message. `on_end` receives the final refusal of the server.

`publish_async` and `publish_all_async` return a `Future`. The publications of one `topic` object leave one by one,
in the order of the calls. Beyond 1024 waiting messages, the `Future` raises `queue.Full` and nothing is sent.
A function set with `add_done_callback` runs on the thread that publishes: keep it short. The common rules
are in [Collections and services](../../docs/reference/services.md#listen-to-a-topic).

### Typed maps and batches

```python
import os
from legio_client import INTEGER, LONG, Nuntius

with Nuntius(os.environ["LEGIO_URL"], token=os.environ["LEGIO_HTTP_TOKEN"]) as client:
    stock = client.map("stock", "AVAILABLE", keys=INTEGER, values=LONG)
    stock.put_all({12: 4, 13: 8})
    if stock.replace(12, 4, 3):
        print(stock.get_all([12, 13]))
    page = stock.page(limit=32)
    print(page.items)
    while page.next is not None:
        page = stock.page(page.next, 32)
        print(page.items)
```

The codecs `TEXT`, `INTEGER`, `LONG` and `UUID_TEXT` have the same format as in Java.
`Codec(encode, decode)` allows a custom deterministic conversion to a string.
All the readers and writers of a map must use the same format.
`replace(key, expected, new_value)` and `remove(key, expected)` return a boolean.
Batches and pages accept at most 64 entries. The server limits batch requests to 4 MiB.
Each write is atomic per key. A batch can be partly applied if an error occurs.
The asynchronous operations of Java (`getAsync`, `putAsync`…) have no equivalent: this client is blocking and
can be used from several threads. To run several calls at the same time, use the futures of the standard
library. The number of threads then bounds the requests in progress:

```python
from concurrent.futures import ThreadPoolExecutor

with ThreadPoolExecutor(8) as pool:
    lectures = [pool.submit(stock.get, produit) for produit in (12, 13)]
    print([lecture.result() for lecture in lectures])
```

To go through the entries, read the first page with `stock.page(limit=32)`.
As long as `page.next` is something other than `None`, call `stock.page(page.next, 32)`
to read on. To filter with an offset, use
`observe().page(name, filter="fr", offset=0, limit=50)`.
This view returns descriptions, with `columns="KEYS"` for the keys alone and
`kind="REPLICATED"` for a replica. The `matched` total is `None` if the filtering
stops before the end. The rights also apply to `observe().maps()`.
`replicated_map("rates", keys=INTEGER, values=LONG)` reads the local copy of the server,
with asynchronous propagation. Conditional operations, batches and cursor pages
are reserved for partitioned maps. The `ReplicatedMap` view offers `name`, `get`, `put`,
`remove`, `contains_key`, `size` and `clear`. Its interface excludes the batch methods and the TTL.

`crdt_set(name, INTEGER)`, `queue(name, 32, codec=INTEGER)`, `topic(name, 128, codec=INTEGER)`,
`ring_buffer(name, 1000, codec=INTEGER)` and `list(name, INTEGER)` use the same codecs.
`poll()` removes the element even if the codec cannot read it.

### Remote compute and coordination

```python
import os
from legio_client import Nuntius, Query

with Nuntius(token=os.environ["LEGIO_HTTP_TOKEN"]) as client:
    calcul = client.compute()
    plan = Query("cities", "this = 'Paris'", ["__key"])
    page = calcul.query(plan)
    while True:
        for ligne in page.rows:
            print(ligne.values[0].value)
        if page.next is None:
            break
        page = calcul.query(plan, cursor=page.next)
    print(calcul.count("cities", "DISTINCT").count)
    # Server with three CP members or more
    with client.open_session(lease_millis=30_000) as session:
        print(session.add_and_get("visites", 1))
```

`compute()` groups `applications()`, `undeploy(id)`, `query(plan)`,
`jobs()`, the operations by identifier and the dataset counts. The return values are
typed. Deploying the JAR remains a separate privileged operation. The plans and
their limits are [shared with Java](../../legio-api/README.md#compute-and-coordination).

Each session has its own locks and permits. Durations are in milliseconds.
`increase_permits(name, n)` and `reduce_permits(name, n)` change the permits of a semaphore, `drain_permits(name)` takes those that
are free. A change out of bounds raises `LegioError` with status 409. A server without `CP_SEMAPHORE_PERMITS` raises
`UnsupportedCapability`. See [the bounds and the failures](../../docs/reference/cluster.md#semaphore-permits).
`session.map(name, INTEGER, LONG)` gives a typed view of a CP map, whose `update` prepares a step of `transact`.
`put_if_absent(key, value)` returns `None` if the call created the entry, or the value already present. `set` and `delete`
write without reading or returning the old value. All three also exist on the session (`map_put_if_absent`, `map_set`,
`map_delete`), and a server without `CP_MAP_WRITES` raises `UnsupportedCapability`.
See [the writes of a CP map](../../docs/reference/cluster.md#cp-maps-and-transactions).
`try_lock` returns zero on a timeout. Pass any positive token to the
protected resource, which must reject stale tokens. Call `renew()` before the lease
ends during pauses. After `SessionLost`, abandon the tokens and the session.

### Find a computation again after a disconnection

```python
import os
from legio_client import Nuntius, Task

jeton = os.environ["LEGIO_HTTP_TOKEN"]
with Nuntius(os.environ["LEGIO_SERVER"], token=jeton) as client:
    recu = client.compute().submit_detached(
        "cloture-42", Task("finance-v1", "finance.Total"),
        readers=["matin"], controllers=["exploitation"], retention_millis=21_600_000,
    )
    print(recu.id, recu.accepted_at, recu.created)

# In another process, on the member named matin
with Nuntius(os.environ["LEGIO_MORNING_URL"], token=jeton) as client:
    calcul = client.compute()
    suivi = calcul.job("cloture-42")
    if suivi and suivi.state == "SUCCEEDED":
        resultat = calcul.result(suivi.id)
        if resultat.output_map:
            print(resultat.output_map, resultat.entries)
        else:
            print(resultat.value)
```

The rights designate members of the cluster. If `SubmissionUnknown` is raised,
repeat exactly the same request to get the original receipt.
An identifier already taken by another definition gives `LegioError` 409.
A read after expiration gives `LegioError` 410. The result of a failed computation gives
`LegioError` 409 with the error of the computation. The default retention is
24 h from the success. `cancel` keeps the identifier. `remove_job` frees it
and also removes services or periodic tasks. See the
[common guarantees and limits](../../legio-api/README.md#detached-computation).

[Durable tasks](../../docs/reference/compute.md#durable-tasks) use their own
methods: `submit_task`, `task_status`, `read_result`, `cancel_task`, `release_result` and
`take_result`. If `TaskUnknown` is raised, a cancellation, a release or a removal may have
succeeded: read `task_status` before you start again. A server without `DURABLE_TASKS` raises
`UnsupportedCapability`.

### Schedule a task

```python
import os
from legio_client import Nuntius, Schedule, Task

with Nuntius(os.environ["LEGIO_URL"], token=os.environ["LEGIO_HTTP_TOKEN"]) as client:
    calcul = client.compute()
    total = Task("finance-v1", "finance.Total")
    calcul.schedule("nuit", "0 1 * * *", total)                        # 01:00 UTC
    calcul.schedule("cours", Schedule.fixed_rate(30_000), total)       # every 30 s
    calcul.schedule("tri", Schedule.fixed_delay(300_000), total)       # 5 min after each end
    calcul.schedule("rappel", Schedule.after(600_000), total)          # once, in 10 min
    for passage in calcul.runs("cours"):
        print(passage.due_millis, passage.result, passage.error)
    calcul.cancel("cours")
```

Durations are in milliseconds. `runs(id)` returns the last ten runs of a periodic task.
A `Schedule` requires `SCHEDULE` and `runs` requires `SCHEDULE_RUNS` in `client.capabilities()`, otherwise the call raises
`UnsupportedCapability`. The cron expression as text works with all servers. The
[guarantees are those of Java](../../docs/reference/compute.md#delayed-and-periodic-tasks).

### Run a durable batch

```python
import os
from legio_client import DurableRequest, Nuntius

with Nuntius(os.environ["LEGIO_SERVER"], token=os.environ["LEGIO_HTTP_TOKEN"]) as client:
    calcul = client.compute()
    copie = calcul.freeze_map("positions", "positions/2026-12-24")
    code = calcul.freeze_code(["calcul.jar", "taux.jar"])
    demande = DurableRequest(
        "cloture-42", "exemple.Scenario", 0, 100_000, "resultats-42", code,
        parameters={"graine": "42"}, sources=[copie.name],
    )
    recu = calcul.submit_durable(demande)
    print(recu.id, recu.accepted_at, recu.created)
```

The computation class stays in Java. See [how to write it and how to configure the
servers](../../legio-batch/README.md#run-without-a-java-application). If `SubmissionUnknown` is raised or
if all the servers stop, send the same request again.

`durable_progress` says [what is saved and what a stop would cost](../../legio-batch/README.md#follow-a-batch-and-measure-the-risk):

```python
    suivi = calcul.durable_progress("cloture-42")
    print(suivi.saved, suivi.unsaved, suivi.failed, suivi.protection.margin)
```

### Run a workflow described in a file

```python
import os
from pathlib import Path
from legio_client import Nuntius

with Nuntius(os.environ["LEGIO_SERVER"], token=os.environ["LEGIO_HTTP_TOKEN"]) as client:
    fichier = Path("ventes.yaml").read_text(encoding="utf-8")
    print(client.workflows().submit(fichier, {"day": "2026-12-31"}, "TEXT"))
    print(client.workflows().status("ventes-2026-12-31", "TEXT"))
```

A file that needs fixing raises `LegioError` with status 400: its JSON body gives the line and the cause of each mistake.
If `SubmissionUnknown` is raised, send the same file again. See [how to write the
file](../../docs/guides/workflow-files.md).

## Legio HTTP v1

On a demo map `cities`, with an account that has the `rw=cities` right:

```python
import os
from legio_client import Legio

with Legio("http://127.0.0.1:8080", token=os.environ["LEGIO_HTTP_TOKEN"]) as client:
    client.put("cities", "FR", "Paris")
    print(client.get("cities", "FR"))  # Paris
    print(client.delete("cities", "FR"))  # True
    print(client.get("cities", "FR"))  # None
```

Use HTTPS outside the local machine. The client checks the certificate with the trusted
authorities of the system. For a local server without authentication, `Legio()` uses
`http://127.0.0.1:8080`. The library itself reads no environment variable.

### Behavior of the v1 protocol

- Pass the names, keys and values directly as strings. The client encodes each
  segment of the path separately. The key `"été + /?"` designates a single entry.
- `put` creates or replaces the value and returns its previous value or `None`. The server accepts at most
  1,048,576 bytes in UTF-8. A value of another type stays intact and gives HTTP 409.
- `get` preserves line breaks and empty strings. Only an absent key gives `None`.
- `remove` returns the deleted value or `None`.
- `delete` returns `True` if the key was deleted, `False` if it was absent.
- These methods accept the optional `consistency` parameter, for example
  `client.get("cities", "FR", consistency="QUORUM")`. The levels are `ONE`, `QUORUM`, `ALL`
  and `AVAILABLE`. Without this parameter, the server applies its default setting.

## Errors

`LegioError.status` contains the HTTP status and `LegioError.code` the error code, if any.
The text of the response is available in `LegioError.body`. An invalid token gives 401,
an insufficient right 403. In v1, if the server does not confirm the requested level, the client raises `LegioError` with the code `consistency_not_confirmed`, even after an HTTP success.

The client keeps its connections open from one call to the next, at most eight per server, and replaces
those that have stayed idle for ten seconds. So keep the same client for the whole life of the program,
including across several threads, then close it with `close()` or a `with` block.

Set the timeout of the network operations in seconds
with `Legio(timeout=15)` or `Nuntius(timeout=30)`. Nuntius adapts this timeout for transfers,
long processing, streams and queues. The network errors of Python, including `TimeoutError`,
are raised directly, except when a stream resumes. The clients follow no redirect
and send no write again. Only a read (`GET`) is sent again, once, if the server has
closed the connection that was kept open. After a lost connection, a
timeout or a 5xx error, read the key again before you decide to rewrite it. The change may already
have taken effect. Only one 503 error of a map is an exception: with the code `unavailable`, nothing was written.

## Failover between servers

```python
import os
from legio_client import Nuntius

with Nuntius(["https://a.example", "https://b.example"], token=os.environ["LEGIO_HTTP_TOKEN"]) as client:
    print(client.map("cities").get("FR"))
```

Use trusted origins of one cluster and with the same scheme. With a list,
even of a single address, Nuntius probes `/health/ready` without a token before each new call.
The last server selected has priority. Only the servers that are ready and announce
`X-Legio-Protocol: nuntius/1` are suitable. A 401 or 403 refusal stops the selection.
If all are unavailable or incompatible, the call raises `ConnectionError`. The next one
tries the selection again. A URL passed as a string keeps the direct connection without a probe.

The failover takes place before the request is sent. An interrupted write may have succeeded and will not be replayed
on another server. CP sessions and the streams of `subscribe` and `watch` stay on the initial server.
Target a single address for local operations and for the maintenance of a specific node.

"""What an application does with a Python client, against servers of any version.

    python3 client.py LIBRARY URL[,URL] TAG DIRECTORY APPLICATION.jar [newer]

LIBRARY holds legio_client: a wheel or a source directory. "newer" runs one operation for each capability
instead: the right answer, or UnsupportedCapability and nothing changed. The token comes from TOKEN.
Prints @@operation<TAB>ok, "unsupported" or what went wrong, then @@.
"""

import os
from pathlib import Path
import sys
import time

sys.path.insert(0, sys.argv[1])
import legio_client  # noqa: E402

URLS, TAG, DIRECTORY, APPLICATION = sys.argv[2].split(","), sys.argv[3], Path(sys.argv[4]), sys.argv[5]


def eventually(condition):
    deadline = time.monotonic() + 5
    while time.monotonic() < deadline:
        if (value := condition()) is not None:
            return value
        time.sleep(0.02)
    return "nothing in 5 s"


def old(client):
    """The operations of the published version: (name, expected answer, call)."""
    orders, key = client.map("orders"), TAG + "-"
    queue, counter = client.queue(f"queue-{TAG}", 100), client.counter(f"counter-{TAG}")
    chosen, rates = client.crdt_set(f"set-{TAG}"), client.replicated_map(f"replicated-{TAG}")
    compute, task = client.compute(), legio_client.Task(f"app-{TAG}", "app.Tick")

    def pages():
        cursor = None
        seen = set()
        while True:
            page = orders.page(cursor, 8)
            if (key + "1", "e") in page.items:
                return True
            cursor = page.next
            if cursor is None or cursor in seen:
                return False
            seen.add(cursor)

    def watch():
        with client.watch("orders", key + "watched") as feed:
            orders.put(key + "watched", "hello")
            return eventually(feed.poll).value

    def topic():
        news = client.topic(f"topic-{TAG}", 100)
        news.publish("m1")
        news.publish("m2")
        with news.subscribe(0) as feed:
            return [eventually(feed.poll).value for _ in range(2)]

    def lock():
        with client.open_session() as one, client.open_session() as two:
            granted = one.try_lock(f"lock-{TAG}", 5000) > 0
            seen = two.is_locked(f"lock-{TAG}"), two.try_lock(f"lock-{TAG}", 100)
            one.unlock(f"lock-{TAG}")
            one.renew()
            return granted, *seen, two.is_locked(f"lock-{TAG}")

    def semaphore():
        with client.open_session() as session:
            slots = f"slots-{TAG}"
            taken = session.init_semaphore(slots, 4), session.try_acquire(slots, 3), session.available_permits(slots)
            session.release(slots, 3)
            return *taken, session.available_permits(slots)

    def numbers():
        with client.open_session() as session:
            name = f"long-{TAG}"
            return (
                session.add_and_get(name, 5),
                session.get_and_add(name, 1),
                session.compare_and_set(name, 6, 9),
                session.get(name),
            )

    def cp_map():
        with client.open_session() as session:
            name = f"cpmap-{TAG}"
            return (
                session.map_put(name, "k", "v"),
                session.map_get(name, "k"),
                session.map_keys(name),
                session.map_compare_and_set(name, "k", "v", "v2"),
                session.map_remove(name, "k"),
            )

    def job():
        created = compute.submit(f"job-{TAG}", task)
        return created, eventually(lambda: "SUCCEEDED" if compute.job(f"job-{TAG}").state == "SUCCEEDED" else None)

    def processor():
        orders.put(key + "p", "a")
        compute.execute_on_key("orders", key + "p", legio_client.Processor("APPEND", "!"))
        return orders.remove(key + "p")

    def file():
        sent, received = DIRECTORY / f"sent-{TAG}", DIRECTORY / f"received-{TAG}"
        sent.write_bytes(bytes(2 << 20))
        received.unlink(missing_ok=True)
        client.files("reports").upload(f"/{TAG}.bin", sent)
        client.files("reports").download(f"/{TAG}.bin", received)
        return sent.read_bytes() == received.read_bytes()

    return [
        ("map put", None, lambda: orders.put(key + "1", "a")),
        ("map get", "a", lambda: orders.get(key + "1")),
        ("map put with a time to live", "a", lambda: orders.put(key + "1", "b", 3_600_000)),
        (
            "map putIfAbsent",
            (False, True),
            lambda: (orders.put_if_absent(key + "1", "c"), orders.put_if_absent(key + "2", "c")),
        ),
        (
            "map replace",
            (True, False, True),
            lambda: (
                orders.replace(key + "1", "d"),
                orders.replace(key + "1", "x", "e"),
                orders.replace(key + "1", "d", "e"),
            ),
        ),
        (
            "map putAll, getAll",
            {key + "1": "e", key + "3": "é ;\t\n"},
            lambda: (orders.put_all({key + "3": "é ;\t\n"}), orders.get_all([key + "1", key + "3", key + "none"]))[1],
        ),
        ("map page", True, pages),
        ("map remove", ("e", True), lambda: (orders.remove(key + "1"), orders.remove(key + "2", "c"))),
        ("map removeAll", {key + "3": "é ;\t\n"}, lambda: orders.remove_all([key + "3", key + "none"])),
        ("map watch", "hello", watch),
        (
            "queue",
            (True, 1, "a", "a", None),
            lambda: (queue.offer("a"), queue.size(), queue.peek(), queue.poll(5000), queue.poll()),
        ),
        ("topic", ["m1", "m2"], topic),
        ("counter", (3, 2), lambda: (counter.add_and_get(3), counter.decrement_and_get())),
        (
            "set",
            (True, ["a"], True, []),
            lambda: (chosen.add("a"), list(chosen.values()), chosen.remove("a"), list(chosen.values())),
        ),
        (
            "replicated map",
            (None, "v", 1, "v"),
            lambda: (rates.put("k", "v"), rates.get("k"), rates.size(), rates.remove("k")),
        ),
        ("CP lock", (True, True, 0, False), lock),
        ("CP semaphore", (True, True, 1, 4), semaphore),
        ("CP atomic long", (5, 5, True, 9), numbers),
        ("CP map", (None, "v", ["k"], True, "v2"), cp_map),
        ("deploy", True, lambda: client.admin().deploy(f"app-{TAG}", APPLICATION)),
        (
            "task on every server",
            3,
            lambda: len({answer.value for answer in compute.execute(task, legio_client.Destination("ALL"))}),
        ),
        ("job", (True, "SUCCEEDED"), job),
        (
            "cron schedule",
            (True, True),
            lambda: (compute.schedule(f"cron-{TAG}", "0 3 * * *", task), compute.remove_job(f"cron-{TAG}")),
        ),
        ("processor", "a!", processor),
        ("file", True, file),
        ("observation", 3, lambda: len(client.observe().cluster_info().members)),
        ("identifiers", False, lambda: client.next_id() == client.next_id()),
    ]


def newer(client):
    """One call for each capability: (name, expected answer, call)."""
    names, orders, kept = legio_client, client.map("orders"), f"{TAG}-kept"
    orders.put(kept, "v")
    client.admin().deploy(f"app-{TAG}", APPLICATION)
    compute, task = client.compute(), legio_client.Task(f"app-{TAG}", "app.Tick")

    def heard(listen, change):
        seen = []
        with listen(seen.append):
            change()
            eventually(lambda: seen or None)
        return len(seen)

    rates, heard_queue = client.replicated_map(f"newer-{TAG}"), client.queue(f"heard-{TAG}", 10)
    heard_set = client.crdt_set(f"heard-{TAG}")

    def permits():
        with client.open_session() as session:
            slots = f"newer-slots-{TAG}"
            session.init_semaphore(slots, 2)
            session.increase_permits(slots, 1)
            drained = session.drain_permits(slots)
            session.release(slots, drained)
            return drained

    def reference():
        held = client.atomic_reference(f"newer-{TAG}")
        held.set("a")
        return held.compare_and_set("a", "b"), held.get()

    def filled(name):
        entries = client.map(name)
        entries.put_all({"a": "1", "b": "2"})
        return entries

    def size():
        client.crdt_set(f"size-{TAG}").add("e")
        return client.crdt_set(f"size-{TAG}").size()

    def contains():
        client.crdt_set(f"contains-{TAG}").add("e")
        return client.crdt_set(f"contains-{TAG}").contains("e")

    def ring():
        buffer = client.ring_buffer(f"newer-{TAG}", 10)
        buffer.add("a")
        return buffer.bounds().size

    def rate():
        created = compute.schedule(f"rate-{TAG}", legio_client.Schedule.fixed_rate(1000), task)
        eventually(lambda: compute.runs(f"rate-{TAG}") or None)
        return created, len(compute.runs(f"rate-{TAG}")) > 0, compute.remove_job(f"rate-{TAG}")

    def runs():
        compute.schedule(f"cron-{TAG}", "0 3 1 1 *", task)
        return compute.runs(f"cron-{TAG}"), compute.remove_job(f"cron-{TAG}")

    multi = client.multi_map(f"newer-{TAG}")
    return [
        (names.MAP_PUT_IF_ABSENT_TTL, True, lambda: orders.put_if_absent(f"{TAG}-absent", "v", 3_600_000)),
        (names.MAP_SET_TTL, True, lambda: orders.set_ttl(kept, 3_600_000)),
        (names.MAP_MAX_IDLE, None, lambda: orders.put(f"{TAG}-idle", "v", 3_600_000, 3_600_000)),
        (
            names.MAP_ENTRY_LISTENER,
            1,
            lambda: heard(lambda on: orders.add_entry_listener(on, kept), lambda: orders.put(kept, "v")),
        ),
        (names.REPLICATED_ENTRY_LISTENER, 1, lambda: heard(rates.add_entry_listener, lambda: rates.put("k", "v"))),
        (names.QUEUE_ITEM_LISTENER, 1, lambda: heard(heard_queue.add_item_listener, lambda: heard_queue.offer("e"))),
        (names.SET_ITEM_LISTENER, 1, lambda: heard(heard_set.add_item_listener, lambda: heard_set.add("e"))),
        (names.MAP_REMOVE_ALL_PREDICATE, 1, lambda: filled(f"removed-{TAG}").remove_all(where="this = '1'")),
        (
            names.MAP_EXECUTE_ON_ENTRIES,
            1,
            lambda: filled(f"changed-{TAG}").execute_on_entries(legio_client.Processor("APPEND", "!"), "this = '1'"),
        ),
        (names.QUEUE_OFFER_WAIT, True, lambda: client.queue(f"newer-{TAG}", 10).offer("e", 1000)),
        (names.SET_CONTAINS, True, contains),
        (names.SET_SIZE, 1, size),
        (names.COUNTER_SESSION, 2, lambda: client.counter(f"newer-{TAG}").session().add_and_get(2)),
        (names.MULTIMAP, (True, ["v"]), lambda: (multi.add("k", "v"), multi.values("k"))),
        (names.CP_SEMAPHORE_PERMITS, 3, permits),
        (names.ATOMIC_REFERENCE, (True, "b"), reference),
        (names.TOPIC_PUBLISH_ALL, True, lambda: client.topic(f"newer-{TAG}", 10).publish_all(["a", "b"]) >= 0),
        (names.SCHEDULE, (True, True, True), rate),
        (names.SCHEDULE_RUNS, ([], True), runs),
        (names.RINGBUFFER, 1, ring),
    ]


def main():
    modern = sys.argv[6:] == ["newer"]
    with legio_client.Nuntius(URLS if len(URLS) > 1 else URLS[0], token=os.environ["TOKEN"]) as client:
        calls = (newer if modern else old)(client)
        for name, expected, call in calls:
            try:
                answer = call()
                outcome = "ok" if answer == expected else f"wrong: expected {expected!r} got {answer!r}"
            except Exception as failure:
                missing = modern and isinstance(failure, legio_client.UnsupportedCapability)
                outcome = "unsupported" if missing and failure.capability == name else repr(failure)
            print(f"@@{name}\t{outcome}".replace("\n", " "), flush=True)
        if modern:
            for name in client.capabilities() - {name for name, _, _ in calls}:
                print(f"@@{name}\tnot covered")
            left = client.map("orders").get_all([f"{TAG}-kept", f"{TAG}-absent", f"{TAG}-idle"])
            print(f"@@map after the refusals\t{sorted(left.items())}")
    print("@@")


if __name__ == "__main__":
    main()

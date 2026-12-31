[Legio guides](../README.md) / [Reference](../../REFERENCE.md) · [Français](list.fr.md)

<!-- Keep in sync with list.fr.md. -->

# List

An ordered list shared by the cluster. It keeps duplicates, and each element is read, replaced or removed by its index.

## Try it

```java
static void prepare(Legio legio, String order) {
    LegioList<String> steps = legio.list(order);
    steps.add("unload");                             // 0, its index
    steps.add("check");
    steps.add("unload");                             // a duplicate is kept
    steps.add(0, "open");                            // the others move up by one
    steps.set(2, "weigh");                           // "check", the element replaced
    steps.remove(3);                                 // "unload", the element removed

    String cursor = null;
    do {
        var page = steps.page(cursor, 500);
        page.elements().forEach(System.out::println); // open, unload, weigh
        cursor = page.next();
    } while (cursor != null);
}

try (LegioNode node = LegioNode.start(); Legio client = Nuntius.connect(uri, token)) {
    prepare(node, "order-1");
    prepare(client, "order-2");
}
```

Run `./gradlew demo -Pdemo=list` to see two members change the same list, and a traversal that is told to start again.

The types are `io.fginc.legio.api.Legio` and `LegioList`. The members need the
[`legio-collections`](../../legio-collections/README.md) module, all in the same version. The server includes it. For elements
other than text, give a `Codec`:

```java
LegioList<Integer> scores = legio.list("scores", Codec.INTEGER);
```

| | Data member | Lite member | Nuntius, one server | Nuntius, several servers |
|---|---|---|---|---|
| Every method | yes | yes | yes | yes |
| Condition | `legio-collections` on every member | the same | a server that offers `list/1` | the call goes to a server that offers `list/1` |

A list, a [queue](services.md) or a [ring buffer](ring-buffer.md)? A queue gives each element to one consumer. A ring buffer
numbers its elements for good and drops the oldest. A list keeps everything until it is removed, in an order that you choose.

## Rules

| Subject | Rule |
|---|---|
| Number of elements | `MAX_SIZE`, 10,000 at most |
| Size of the elements together | `MAX_BYTES`, 1 MiB at most in UTF-8 |
| Full list | `add` throws an `IllegalStateException`, and so does `set` with an element that is too long. Nothing has changed |
| Index of `get`, `set`, `remove` | 0 to `size() - 1`. Outside: `IndexOutOfBoundsException`, nothing has changed |
| Index of `add(index, element)` | 0 to `size()`. The size adds at the end |
| Duplicates | kept, each at its own index |
| `null` | refused |
| Empty list | takes no memory. A list exists as soon as it has an element |
| Name shared with a map | two separate structures, with the same access rights |

## Concurrent changes

Each method is one atomic step, run by the primary of the list. All the writes, whoever sends them, follow one order, and
every reader sees their result in this order. Two members that add at the same time both keep their element, one after the other.

**An index is only true at the moment of the call.** If someone inserts or removes an element before it, the
same index designates another element at your next call. `get(3)` followed by `remove(3)` can remove an element that you have not
read. `set` and `remove` return the element they took away: compare it with the one you expected.

No operation finds an element by its value, or checks the element before it replaces it. When several programs edit the same positions, let
one of them do it, or hold a [CP lock](cluster.md#cp-locks-counters-and-semaphores) around the read and the write.

## Reading a long list

`page(cursor, limit)` gives consecutive elements and the cursor of the following page: `null` to start, then
`page.next()`, until it is `null`. The cursor is a text. It holds on every member and every client of the cluster, does not expire, and
keeps nothing on the members.

| Between two pages | What the traversal does |
|---|---|
| An element is added at the end | goes on, and sees it |
| An element is replaced | goes on, and sees it before or after the change |
| An element is inserted before the end, or removed | `ConcurrentModificationException` |
| Another member becomes the primary, and the list is written | `ConcurrentModificationException` |

A traversal therefore never skips an element and never gives one twice without telling you. After the exception, start
again with `null`.

One page is read in one step. With `MAX_SIZE` as the limit it is the whole list at one moment, at most 1 MiB. Prefer it when
other programs keep inserting and removing: a traversal in several pages might never reach the end.

## Why it is not a `java.util.List`

`java.util.List` promises an iterator, `contains`, `equals`, `sort`, `subList` and streams. Over a network, each would
either make one call per element or copy everything, and none would be atomic. For these, take a copy and work on it:

```java
List<String> copy = steps.page(null, LegioList.MAX_SIZE).elements();
```

## Failures

A change that has been acknowledged is on the primary and on the backups that answered in time. It has the guarantees of a write
to a map [without an explicit level](maps.md#consistency-per-operation). The order of the elements is part of what is
copied: it survives a change of primary.

| What happens | What the caller gets | What to do |
|---|---|---|
| A member joins or leaves properly | nothing: the list follows. A traversal can get a `ConcurrentModificationException` | start the traversal again |
| The primary stops before the call is sent | the call waits for the next primary | nothing |
| The answer to a read is lost | a member asks again; Nuntius throws a `LegioException` | read again |
| The answer to a write is lost | `UnknownOutcomeException`: the change was made once, or not at all | see below |
| The new primary misses the last changes | the list as it was before them. A traversal that had read further gets a `ConcurrentModificationException` | start the traversal again |
| Every copy is lost | an empty list. A traversal gets a `ConcurrentModificationException` | fill the list again |
| A split ends | one side keeps its list whole, the changes of the other side are lost | see below |
| The server is older | `UnsupportedCapabilityException`, nothing has changed | update the server |
| The server refuses the access | `LegioException`, caused by an `HttpStatusException` 401 or 403 | check the rights |

**After an `UnknownOutcomeException`, do not simply repeat the write.** A second `add` can add the element twice, and a second
`remove` can take away the next element. Read the list first. This only gives an answer if you can recognise the element: put an
identifier in it when the list can hold equal ones. A second `set` is harmless as long as nobody moves the elements.

If a network partition splits the cluster, both sides can accept changes to the same list. When they join again, one of
the two lists is kept whole: they are not merged. [Split-brain protection](cluster.md#split-brain-protection) keeps the
smaller side from accepting changes.

The elements stay in memory and are not covered by map encryption or by persistent maps.

## Cost

The whole list is one entry of one partition.

| Operation | Between the caller and the primary | On the primary | To each backup |
|---|---|---|---|
| `add`, `set`, `remove` | one element | rewrites the whole list | the whole list |
| `get` | one element | skips the elements before the index | nothing |
| `page` | the elements of the page | skips the elements before the page | nothing |
| `size` | a number | reads a number | nothing |

A list that holds 1 MiB therefore moves about 1 MiB per write and per backup, for one small element. Filling a list one element at a
time costs in total the square of its size, and adding at the end costs as much as inserting at the start.

- Keep a few hundred small elements when writes are frequent. The limits protect the cluster, they are not a target.
- A list never spreads over several members. Cut a large one into several, one per order or per day for example.
- To read many elements, take pages rather than one `get` per index.

## Over HTTP

Nuntius uses the capability `list/1`, which the server [announces](maps.md#capabilities-of-a-server). A server
that lacks it does not know the routes and changes nothing. The [routes](../../legio-server/README.md#structures-distribuées)
follow the rights given to the exact name: `read=steps` for `get`, `size` and `page`, `rw=steps` for the
changes. The Python client offers the same operations with `list("steps")`.

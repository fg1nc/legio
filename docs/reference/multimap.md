[Legio guides](../README.md) / [Reference](../../REFERENCE.md) · [Français](multimap.fr.md)

<!-- Keep in sync with multimap.fr.md. -->

# MultiMap

Several distinct values under one key, added and removed one by one without reading the others first.

## Try it

```java
static void follow(Legio legio) {
    LegioMultiMap<String, String> orders = legio.multiMap("orders");
    orders.add("ada", "order-1");      // true
    orders.add("ada", "order-2");      // true
    orders.add("ada", "order-1");      // false: already there, it keeps its place
    orders.values("ada");              // [order-1, order-2]
    orders.count("ada");               // 2
    orders.remove("ada", "order-1");   // true
    orders.removeAll("ada");           // [order-2], and the key is gone
}

try (LegioNode node = LegioNode.start(); Legio client = Nuntius.connect(uri, token)) {
    follow(node);
    follow(client);
}
```

Run `./gradlew demo -Pdemo=multimap` to see two members write under the same key.

The types are `io.fginc.legio.api.Legio` and `io.fginc.legio.api.LegioMultiMap`. The members need
the [`legio-collections`](../../legio-collections/README.md) module, all in the same version. The server includes it. For keys and
values other than text, give a `Codec` for each, as for a [map](maps.md#the-same-code-on-a-member-and-on-a-client):

```java
LegioMultiMap<Integer, Long> lots = legio.multiMap("lots", Codec.INTEGER, Codec.LONG);
```

| | Data member | Lite member | Nuntius, one server | Nuntius, several servers |
|---|---|---|---|---|
| The six methods | yes | yes | yes | yes |
| Condition | `legio-collections` on every member | the same | a server that offers `multimap/1` | the call goes to a server that offers `multimap/1` |

## Rules

| Subject | Rule |
|---|---|
| Order | the order in which the values were added, the same for every reader |
| Duplicates | refused: `add` answers `false`, and the value keeps its place |
| Equality | two values are equal when their encoded UTF-8 texts are equal, not by `equals` |
| Values per key | `MAX_VALUES`, 10,000 at most |
| Bytes per key | `MAX_BYTES`, 1 MiB at most: the sum of the values in UTF-8 |
| Beyond a limit | `add` throws an `IllegalStateException` and changes nothing |
| Key without a value | does not exist: `values` gives an empty list, `count` gives 0 |
| Last value removed | the key disappears with it |
| Keys and names | the same rules as for a map; reserved names are refused |
| Name shared with a map | two separate structures, with the same access rights |

Distinct values make a call safe to repeat: adding twice gives the same content as adding once. For values
that can occur several times, put what tells them apart in the text, such as an identifier.

## Concurrent changes

Each method is one atomic step on its key, run by the primary of the key’s partition:

- two writers on the same key both keep their values, without a lock or a retry in your code;
- if two writers add the same value, only one gets `true`;
- `values` never shows half of a change;
- a value removed by `removeAll` is returned to one caller only.

Nothing is atomic between two keys, or between two calls. `count` followed by `add` is not a reservation.

## Cost of a change

The values of a key form one entry. `add` and `remove` send only the value to the primary, but the primary then
rewrites the whole entry and sends it to each backup. Adding to a key that holds 1 MiB
with one backup therefore moves about 1 MiB between members, for one small value. Filling a key
one value at a time costs in total the square of its size.

- Keep a few tens or hundreds of values per key. The limits protect the cluster, they are not a target.
- For a list that grows without end, add the day or a number to the key.
- `count` returns only the number. `values` and `removeAll` transfer the whole list.

## Failures

A change that has been acknowledged is on the primary and on the backups that answered. It has the guarantees of a write
to a map [without an explicit level](maps.md#consistency-per-operation). The entries follow
their partition when a member joins, leaves or fails.

| What happens | What the caller gets | What to do |
|---|---|---|
| The primary stops before the call is sent | the call waits for the next primary | nothing |
| The answer to a read is lost | a member asks again; Nuntius throws a `LegioException` | read again |
| The answer to a write is lost | `UnknownOutcomeException`: the change may have been applied, once | see below |
| The key is full | `IllegalStateException`, nothing has changed | remove values or use another key |
| The server is older | `UnsupportedCapabilityException`, nothing has changed | update the server |
| The server refuses the access | `LegioException`, caused by an `HttpStatusException` 401 or 403 | check the rights |

After an `UnknownOutcomeException`, a second call always gives the content you wanted:

- `add` again: the value is there once. `false` can mean that the first call had added it;
- `remove` again: the value is gone. `false` can mean that the first call had removed it;
- `removeAll` again: the key is empty, but the values taken by the first call are not returned again. If you must
  process every value, read them with `values`, process them, then `remove` them one by one.

If another program changes the same value in the meantime, the second call applies to what it finds: a repeated
`add` can put back a value that someone has just removed.

If a network partition splits the cluster, both sides can accept changes to the same key. When they join again, one of
the two lists is kept whole: the lists are not merged. [Split-brain protection](cluster.md#split-brain-protection) avoids it.

The values stay in memory and are not covered by map encryption or by persistent maps.

## Over HTTP

Nuntius uses the capability `multimap/1`, which the server [announces](maps.md#capabilities-of-a-server). A server
that lacks it does not know the routes and changes nothing. The [routes](../../legio-server/README.md#structures-distribuées)
follow the rights given to the exact name: `read=orders` for `values` and `count`, `rw=orders` for the
changes. The Python client offers the same operations with `multi_map("orders")`.

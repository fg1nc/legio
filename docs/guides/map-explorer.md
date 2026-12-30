[Legio guides](../README.md) / Operations · [Français](map-explorer.fr.md)

<!-- Keep in sync with map-explorer.fr.md. -->

# Compare maps

In **Données** (Data), on the **Maps** tab, on the server or in `legio-console --ui`, compare the application maps in pages of 20. **Internes** (Internal) shows the structures reserved for Legio separately. **Actualiser** (Refresh) renews the snapshot, even in live mode. With a limited session, only the authorized maps are counted and shown.

1. Spot the large maps. The **volume** measures the serialized keys and values of the primaries. The **mémoire estimée** (estimated memory) includes the copies and the tombstones. It does not represent the total memory of the process.
2. Refresh after a period of traffic. The reads add up the successful and unsuccessful lookups on the primaries. The writes include the successful deletions. The cumulative counters belong to the members present and can decrease after a departure.
3. Click **Toutes les colonnes** (All columns), then check the **TTL local** (local TTL) and the **cache local** (local cache) from the member concerned. The default TTL can be overridden per write. The hit rate divides the reads served from the cache by the reads that go through this cache. A disabled cache and a cache with no read are displayed separately. On a lite console, these two columns describe the JVM of the console.
4. Click an application map to view its entries. The list reads neither keys nor values.

An empty map appears if it was opened here or configured here by exact name. An empty map opened only on another member can stay invisible. A dash marks an unavailable measurement, for example if a member does not answer. In a partial view, refresh after the members are back.

To automate the reading on the server with your usual rights, use `GET /api/maps?details=overview&group=apps&offset=0`. Replace `apps` with `system` for the internal maps. Increase `offset` by the value of `limit` on each page. The unavailable measurements are absent, `ttl` is an ISO 8601 duration and `cache: null` means a disabled cache.

## Explore JSON values

Open a map from **Données**, on the server in read-only mode or in the console. **Filtrer les clés** (Filter the keys) searches the keys before the pagination. **Filtrer sur un champ JSON** (Filter on a JSON field) shows the field, **Contient…** (Contains…) and the sort, which then work in the browser, on the received page of at most 50 entries. To process the whole map, use a query or a Dataset.

For example, an order can contain this text value.

```json
{"client":{"ville":"Lyon"},"articles":[{"prix":12.5}]}
```

1. Select a row to see the structure and the raw value. The console also copies the key and the value into its edit form.
2. Click **Filtrer sur un champ JSON**, type `client.ville` in the first field, then `lyon` in **Contient…**. The filter ignores case. The missing fields show a dash and match no non-empty filter.
3. Clear the filter and try `articles.0.prix`, then **Champ croissant** (Field ascending). JSON numbers follow the numeric order. The missing fields stay at the end of the list. **Retirer le filtre JSON** (Remove the JSON filter) restores the order of the keys and keeps the page.

The dot separates the fields and the array indexes. Names that contain a dot cannot be reached by this path. The suggestions are limited to 120 paths over eight levels. Values that are encrypted, truncated, unreadable, unstructured or longer than 65,536 characters stay in their initial presentation. The server’s page limits its previews to 2,000 characters. Check the raw value for large integers that exceed the numeric precision of JavaScript.

## Follow the page

Check **Suivre en direct** (Follow live) to read the current page again every two seconds, with the rights of the current session. The fields and the draft of the console stay in place. The **Arrivée** (Arrived) and **Modifiée** (Modified) badges compare two consecutive samples on the same page, from the displayed keys and values. An entry can change page during a redistribution. The changes between two samples and the deletions do not form a history.

The automatic reading is off by default. It is suspended when the tab is hidden or the live mode paused, then stopped when you leave the map. A read error empties the rows and stops the follow-up. Use **Actualiser** after you have restored the access, then turn the follow-up back on if needed. On large maps, the search by key and the high offsets can require a long scan on each read.

[Legio guides](../README.md) · [Français](observatory-partitions.fr.md)

<!-- Keep in sync with observatory-partitions.fr.md. -->

# Spot a heavily used partition

In **Partitions**, on the **Équilibre** (Balance) tab, compare the three columns. Each one shows
a measurement per member and a line at the average. A member can hold few primaries and concentrate
most of the traffic. Click its address to filter the grid, or
a partition number to examine its primary, its copies and its transfers.

| Indicator | What is counted | What is excluded |
| --- | --- | --- |
| Primaires (Primaries) | Partitions assigned to the member by the current view | Backup copies |
| Volume des maps (Map volume) | Bytes of the serialized keys and values of the live entries on the primaries | Backup copies, tombstones and file blocks |
| Activité des maps (Map activity) | Per-key operations evaluated on the primary per second, reads and writes together | Reads served by the local cache, table scans, replication, pings and operations refused before evaluation |

To start from a member, open its panel in **Membres** (Members), then click
**Ses partitions** (Its partitions). The filtered grid also contains its backup copies.
**Comparer les membres** (Compare the members) opens the **Équilibre** tab, limited to the primaries.

## Interpret the gaps

The comparison covers the `ALIVE` data members. For each column, the
ratio compares the measurement with the arithmetic mean of the measured members. A
ratio of 2 × means that the member carries twice the average. The marker
appears in color from **1.5 ×**. A zero average gives no ratio.

For the partitions, the reference is the average of the measured **partitions**
among these same members. The tab offers up to three shortcuts per column
from **3 ×** this average, in decreasing order. The filters keep
the average of the cluster. The panel of a partition gives the ratio for the other partitions.

These thresholds are visual markers. A single active key in an almost
empty map can produce a high ratio without degrading the service. Before you act,
check the absolute quantities, the transfers in progress, the duration of the gap and
the [latencies observed at the HTTP entry](observatory-http.md).

## Understand missing measurements

The service adds the bytes and the local cumulative counter of the primary
to the existing storage report. The field `partitions[].load` of `GET /info` contains
`bytes` and `operations`, or `null` if the active primary provides no measurement.
In the Java API, use `PartitionInfo.load()` on the result of
`clusterInfo()`. The local view `info()` ignores the measurements of the other members.

The browser computes the rate between two samples received at most 6.5 seconds
apart. The actual duration is shown. A batch counts per key
evaluated. A retried attempt can count several times. The counter
includes the Java and HTTP calls handled by the primary. Its scope therefore
differs from the HTTP requests received by a server.

A first read, a restart, a new epoch, a primary
change, a drop of the counter or a missing sample interrupts the calculation.
A dash marks an unknown value. A single partition without a measurement prevents
the calculation of the corresponding total for the member. The averages exclude the
unknowns but include the measured zeros. Check the coverage fractions,
in particular during a migration or with members of different versions.

## Isolate the partitions during an incident

In **Journal** (Event journal), click the detail of a primary change to
find all the partitions concerned, including beyond the eight numbers
of the summary. The grid shows their **current** state. An old event without
identifiers can still be read as text.

On the **Grille** (Grid) tab, choose a member or type an exact number. **Sans copie** (No copy) keeps the
partitions that lack a complete copy, **En transfert** (In transfer) those
that are migrating or synchronizing. Turn on both to see their intersection.
The counters of the buttons relate to the selected member, number and
event, before intersection. The final counter follows the refreshes.
**Tout afficher** (Show all) restores the whole grid.

With the keyboard, the grid is one stop of the Tab key. The arrows, `Home` and `End` move from one partition to another.
`Enter` opens the detail of the partition. Press it again to close the detail.

In a partial view, a member that was not queried is not enough to establish a
risk. The grid uses the total of the collector to tell this situation
from a queried member that no longer answers.

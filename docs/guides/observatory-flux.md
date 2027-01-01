[Legio guides](../README.md) · [Français](observatory-flux.fr.md)

<!-- Keep in sync with observatory-flux.fr.md. -->

# Follow a key and watch the TCP flows

Open **Membres → Flux** (Members → Flows) in [Observatory](../reference/observability.md#web-console), on a server
or with `legio-console --ui`. A lite member can observe the data members.
On a protected server, use an operator token.

![Flows on three data members and a lite observer](../images/observatory-flux.png)

## Try it on a local cluster

1. Start the two servers of the [getting started guide](getting-started.md) and open
   Observatory at <http://localhost:8080/>.
2. Open **Membres → Flux**. Type `orders`, choose **Texte** (Text), enter `A-42` and click
   **Suivre** (Follow). Wait until the primary and the backup are displayed. The partition is
   computed from the key, even when no entry exists yet.
3. In a terminal, run `curl -X PUT --data payée http://localhost:8080/maps/orders/A-42`
   then `curl http://localhost:8081/maps/orders/A-42`.
   Find the write, the read and the replication in **Activité de la clé** (Key activity).
4. If the primary changes, the banner gives the time of observation and the two members.
   **Suivre le primaire** (Follow the primary) recenters the TCP diagram on the new primary.
5. Click **Arrêter** (Stop) to clear the follow-up of the key. The TCP diagram stays active.
   Changing tab in Observatory closes both observations.

## Read the measurements

- **Key.** Choose the stored type. The codecs of the common API store text,
  including for a number. For a native map, choose according to the Java type of the key
  (`String`, `Integer`, `Long` or `UUID`). The internal maps and the maps configured
  as encrypted on the observer are excluded.
- **Placement.** The members shown are those assigned to the partition. The partition
  number opens the grid. Check the synchronization states of the copies there.
- **Activity.** The counters give the differences between two samples, about
  two seconds apart. The primary counts the reads it handled, even without a value, and the mutations
  applied, even if the client did not receive the answer. The reads served by a near
  cache do not go through it. Each backup counts the replication messages it accepted,
  including the retries. The samples of the copies are not simultaneous. You therefore cannot
  infer that a particular write was acknowledged by all the backups.
- **Throughput.** Choose a member to display its exchanges with three peers at a time.
  The arrows show the direction of the bytes of the requests and responses completed over TCP,
  without framing and TLS. The density of the dots grows with the throughput. The measurements include
  the other keys, the computations and the observation probes. No test ping is sent.
  The throughputs stay readable if the animations are reduced.
- **Interruptions.** A dash marks an unknown throughput. After a reconnection, a pause
  or a generation change, two comparable samples are needed. A hidden tab
  suspends the collection. The last eight activity lines stay in the open tab.

## Collection limits

The [HTTP service](../../legio-server/README.md#network-diagnosis) sends the key in the body
of the request. Each queried member keeps the serialized key and its counters in memory
for eight seconds after the last request, then removes them at the next housekeeping pass.
The follow-up reads no value and does not extend the lifetime of the entry.
The name of the map is limited to 256 characters and the serialized key to 4,096 bytes.
The primary and at most the first seven backups are queried. A member accepts
eight distinct keys at the same time. A missing answer or a reached limit gives
**Mesure indisponible** (Measurement unavailable). A new series starts after expiry.

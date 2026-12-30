[Legio guides](../README.md) · [Français](observatory-network.fr.md)

<!-- Keep in sync with observatory-network.fr.md. -->

# Examine a TCP link

In **Membres → Liaisons** (Members → Links), choose two active members under the diagram, then click
**Observer la liaison** (Observe the link). A lite console can examine the exchanges
between two servers this way. The manual test **Tester les liaisons** (Test the links) stays independent.
It sends pings from the local member and shows their results for
one minute.

The first sample gives the volumes since the TCP connections were opened.
The following ones also give the throughput and the average round-trip time of the
exchanges completed between two samples, remote processing included. The line
A → B describes the requests initiated by A and the matching responses of B.
The card of A adds up the requests sent by A and the responses of A to the
requests of B. The cards of the remote members are visible on their page
of the topology. The counters include the messages internal to the cluster,
including the collection when it goes through the link. They exclude the TCP and TLS
encapsulation, the connection delays and the requests without a response.

A dash marks a missing measurement. Without a new exchange, the throughput is zero
and the latency stays unknown. A reconnection or an interruption of more
than eight seconds requires a new reference sample. **Suspendre** (Pause) freezes
the last timestamped sample. After a change of member or of generation,
restart the observation explicitly.

Each sample of `GET /api/observatory/link?from=A&fg=1&to=B&tg=2` uses
the identifiers and generations of the two members. The service checks its
registry and asks both sources for the existing counters in parallel,
without asking them to contact each other. An unavailable source gives `null`
for its direction of communication. The page observes one pair at a time, at
most once every two seconds, and stops the collection when you leave
the view. Each service accepts at most four samples per second.

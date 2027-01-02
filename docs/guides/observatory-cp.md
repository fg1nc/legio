[Legio guides](../README.md) · [Français](observatory-cp.fr.md)

<!-- Keep in sync with observatory-cp.fr.md. -->

# Examine consensus and locks in Observatory

Open **Membres → Consensus** (Members → Consensus) in `legio-console --ui` or on the read-only page
of a server. With three servers configured with `LEGIO_CP_MEMBERS=3`, the lite
console can follow the elections without becoming a voter. The observation works
even if the CP service is disabled on the console.

## Read the groups

Each Raft group elects its own leader. For a wait on a lock, look at
**cp-structures**. Find the term, the addresses of the voters and their roles.
An applied index lower than the committed index means that commands are still to be applied.
The columns show the view of each voter at the time of the sample. During an
election, several views can diverge. The summary favors the highest term
observed, then the direct testimony of the leader.

| Indication | Meaning |
|---|---|
| Majorité contactée (Majority contacted) | The leader has committed an entry of its term and the contact check of Raft saw a majority recently. |
| Contact majoritaire perdu (Majority contact lost) | At the time of the sample, the leader no longer saw a recent majority. It may already have given up its role. |
| Quorum inconnu (Quorum unknown) | No usable sample from the leader, or its term has just started. |
| Quorum mesuré par le leader (Quorum measured by the leader) | Page of a server that is not the leader of the group. Only the leader measures the contact with the majority. |
| Non interrogé (Not queried) | Page of a server, for another voter than itself. This is not a failure. |
| Aucun leader observé (No leader observed) | The voters queried at the retained term know no leader. |
| Source indisponible (Source unavailable) | No usable answer from a voter. A `FAILED` member stopped participating after a storage error. |

Click **Voir les élections** (View the elections) to find the changes of term and of
leader in the [events](incidents.md). The loss of a sample generates no
leader-loss event. A very short election can escape the samples.

## Check the locks

The table shows the locks held on the applied copy of the leader of
`cp-structures` that had a recent majority contact. A repeated acquisition
by the same holder increases the counter. A queued request increases the number
waiting. After the last release, the lock leaves the list or goes to the
first requester. Missing telemetry stays distinct from an empty list.

The view presents the first 100 locks by name and the total number. The names
are shortened after 128 characters. Use application names without sensitive
data. Session and thread identifiers, secrets and
*fencing tokens* stay excluded. The samples create no session,
extend no lease and write no command to Raft. To enter
a critical section, always use the lock API.

## Scope and access

- The console, lite or `--data`, queries up to 32 data members that announce
  CP, in their order of arrival, over the cluster transport. The timeout per member
  is one second. The coverage shown includes the non-voting CP members.
- The page of the server observes only its own copy. On a follower,
  use the console to see the locks of the leader and the remote roles.
- The service samples the groups about every five seconds, even after
  the browser is closed. After 13 seconds without a sample, the view says that
  the measurement is stale. The API `GET /api/observatory/cp` reads the last sample
  in memory with the operator rights of the server or the session of the console.

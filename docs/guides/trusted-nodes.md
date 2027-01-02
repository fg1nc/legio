[Legio guides](../README.md) · [Français](trusted-nodes.fr.md)

<!-- Keep in sync with trusted-nodes.fr.md. -->

# Trusted Nodes

**To try it on a single Mac**, follow the [demo with two consoles and an HTTPS server](#two-consoles-and-an-https-server-on-a-mac). For a cluster on several machines, start below.

**Goal** — make two Legio members talk to each other on a private network, then withdraw access from one of them. Each member has its own private key and its mTLS certificate. The administrator controls the list of accepted certificates. The usual discovery, by multicast or by seed addresses, stays independent of this authorization.

This mode is optional. For a managed cluster, configure **all** its members with distinct profiles. A client of the HTTP API is not a member and keeps its own rights.

> **Availability.** The authority must stay reachable. Members query it at startup, then about every second. Without a renewal for ten seconds, exchanges between members are blocked. A long outage can cause a network partition and affect writes. Start with a test cluster on a private network.

## Prepare the machines

The example uses an authority at `192.168.1.10`, a first member on the same machine and a second one at `192.168.1.11`. Replace these addresses with your fixed IPv4 addresses or your DNS names. On a single machine, use `127.0.0.1` everywhere and assign `LEGIO_PORT=5702` to the second member. To host the first member elsewhere, add `--node-host ADRESSE` to `init` and transfer its profile confidentially.

Install a JDK 25 with `keytool` on the machines that create or sign certificates. From the sources, at the root of the repository, on macOS or Linux:

```sh
./gradlew :legio-cli:installDist :legio-console:installDist :legio-server:installDist :legio-examples:installDist
export PATH="$PWD/legio-cli/build/install/legio/bin:$PWD/legio-console/build/install/legio-console/bin:$PWD/legio-server/build/install/legio-server/bin:$PWD/legio-examples/build/install/legio-demo/bin:$PATH"
umask 077
```

Set the variables you need again in each terminal. On Windows, use the `.bat` launchers, PowerShell variables and an ACL limited to the owner account. Allow the members to reach the HTTPS port of the authority (5743 by default) and to talk to each other on their TCP ports (5701 by default). The protocol does not cross a NAT automatically.

## 1. Create the cluster and start its authority

On the administrator machine, choose paths that do not exist yet. Their parent directories must already exist.

```sh
export LEGIO_AUTHORITY_DIR="$HOME/.legio-trust"
legio cluster init --host 192.168.1.10 --node node-01 --out "$HOME/node-01"
legio-console --trust-admin
```

The first member is approved during initialization. To change the admission port, add for example `--port 5744` to `init`. Open the private link printed by the console on the administrator machine. It gives all rights on the registry. Do not copy it into a ticket or into shared logs. Restarting the console generates a new link.

The administration process joins no cluster. Its HTTPS listener serves admission and the verification of authorizations. To administer the servers from Observatory, [designate a maintenance profile](maintenance.md#trusted-nodes-cluster) with `LEGIO_MAINTENANCE_ADMIN`. This permission is distinct from reading the registry. The management page listens on `127.0.0.1`, on a port assigned at launch. The selector offers **Ardoise** (Slate) by default and **Forêt** (Forest). The last contact shows a renewal with the authority, recorded at most every five seconds. It proves neither presence in the topology nor the state of replication.

**Isolate the authority.** Its directory holds the signing key, the secrets and the registry. Keep it out of the data directories and of any shared folder. On a shared machine, use distinct system accounts and make the authority’s folder inaccessible to the members. In production, prefer a dedicated administration machine. The members’ directories also hold secrets in clear text and private keys. Protect them with the permissions of the system and disk encryption.

## 2. Invite and approve

In a second administrator terminal, use the same `LEGIO_AUTHORITY_DIR` (`~/.legio-trust` by default).

```sh
legio cluster invite node-02 --host 192.168.1.11 --out "$HOME/node-02.invite"
```

Transfer the file to the candidate machine over a confidential and authenticated channel. It contains the address and the HTTPS certificate of the authority, and a single-use token. **The request and its approval must take place within ten minutes of the invitation.**

On the second machine, run the command and leave it open:

```sh
legio cluster join --invite-file "$HOME/node-02.invite" --out "$HOME/node-02"
```

The private key is generated on this machine. The console switches to **À vérifier** (To verify). Compare the 64 characters of the SHA-256 fingerprint shown by the candidate with the one of the request, by phone or in person. If they match, click **Approuver** (Approve). If in doubt, revoke the request.

On the command line on the administrator machine, the same check is done with:

```sh
legio cluster nodes
legio cluster approve node-02 EMPREINTE_SHA256_DU_CANDIDAT
```

After approval, `join` fetches the items of the profile, once only. Wait for the confirmation before you start the member. Delete the copies of the invitation. If the fetch is interrupted, revoke this identity and use a new name and a new folder. Identifiers are reserved permanently. The local registry accepts up to 1,024 identities, history included.

## 3. Start the members

In the account of the first member, with its own profile:

```sh
export LEGIO_TRUST_DIR="$HOME/node-01"
legio-console --data
```

On the second machine:

```sh
export LEGIO_TRUST_DIR="$HOME/node-02"
export LEGIO_SEEDS=192.168.1.10:5701
legio-console --data
```

Type `members` in each console. Both members must be listed. Use `put test cle bonjour` on the first and `get test cle` on the second. A seed address must match the name or the address of the target’s certificate. Without seed addresses, local discovery remains possible if the network allows multicast.

- **Rostra** — replace `legio-console --data` on both machines with `legio-demo rostra --lan`. Use a separate demo cluster. One profile must not serve two applications at the same time.
- **Java** — add the [`io.fginc.legio:legio-trust`](../../legio-trust/README.md) module at runtime, then use `LegioNode.start()` with the environment variable or `LegioNode.start(LegioConfig.builder().trustedNode(Path.of("/chemin/node-02")).seeds("192.168.1.10:5701").build())`.
- **Server** — `legio-server` also requires HTTPS and HTTP credentials. For example, set `LEGIO_HTTP_TOKEN_FILE` to the path of a private file that contains a distinct random token. By default, the server presents the member’s certificate. HTTP clients must then trust `ca.der`. Revoking the member does not, by itself, disable its local API.

The profile provides the identity, the announced address, the secret of the announcements and the TLS stores. Avoid competing manual settings. The built-in TCP transport enforces mutual TLS 1.3, the verification of the target’s name and an up-to-date list of the authorized certificates. A missing or invalid profile at the configured path makes startup fail.

## Check the expiry dates in Observatory

By default, the registry refuses to be read. To delegate reading, choose **one**
console identity reserved for operations. On the administrator machine,
give this identifier when you start the authority. If the authority is already running,
plan its restart and take the ten-second delay of the leases into account.

```sh
LEGIO_TRUST_OBSERVER=observatoire legio-console --trust-admin
```

Invite and approve the `observatoire` profile with the usual procedure, then
on the console machine, with this profile only and in an account separate from the authority:

```sh
LEGIO_TRUST_DIR="$HOME/observatoire" legio-console --ui
```

On every read, the authority checks the authorized name and the lease of the approved profile.
The right is attached to the profile, including when this profile is used outside the interface.
Keep the session link of the console private. No access to the authority’s directory
or to the administration page is needed. The right only allows reading
the identifiers, the decisions and the expiry dates of the certificates.

In **Membres → Nœuds autorisés** (Members → Authorized nodes), check the authority address that is shown.
The table presents three distinct pieces of information.

| Indication | Interpretation |
|---|---|
| Decision | Approval, invitation, waiting, isolation or revocation in the registry. The approval decision stays visible even after the certificate has expired. |
| Local SWIM state | The console looks for the same identifier in its view of the cluster. A revoked member can stay listed during convergence. An identical name proves no TLS identity. |
| End of validity | Local date of the issued certificate. Warning at 30 days or less, then expiry notice. A pending invitation has no certificate yet. |

The console queries the registry every five seconds. On a refusal, an outage
or a sample older than fifteen seconds, it hides the last decisions.
Check the profile and the authorized identifier, then the availability of the authority.
A console without a profile reports that nothing is configured. The table renews
no certificate and changes no decision. To withdraw the read access, remove
`LEGIO_TRUST_OBSERVER` at the next start of the authority. Isolating or revoking
the profile also removes its access from the next request on.

## 4. Withdraw an access

On the page, **Isoler** (Isolate) suspends the links and **Rétablir** (Restore) allows them again. **Révoquer** (Revoke) is final. The matching actions on the administrator machine are independent:

```sh
legio cluster quarantine node-02
legio cluster resume node-02
legio cluster revoke node-02
```

The other members also cut the existing connections when the authorizations are updated. The display of the topology can take some more time. A member certificate expires after 90 days. To replace it, invite a new identity before the expiry date and withdraw the old one after migration. Rotation is not automatic, and [certificate reloading](../reference/security.md#renew-the-certificates) does not apply to these profiles.

**Limits of revocation.** Every approved member can run tasks on the others. Approve only trusted machines and applications. Withdrawing a certificate erases neither the data copies nor the discovery secret already received, and does not stop the process or the computations in progress. In case of compromise, isolate the machine, assess the exposure of the other members and renew the secrets concerned. Back up the authority offline, in an encrypted and consistent way. Restoring an old registry can reactivate accesses withdrawn since the backup.

## Two consoles and an HTTPS server on a Mac

The three members share the same data. Each process uses its own profile. The authority takes one more terminal and does not count in `members`.

| Terminal | Process | Cluster port | Web access |
| --- | --- | --- | --- |
| 1 | Authority | — | Private link printed at launch, admission on port 5743 |
| 2 | `node-01` · console | 5701 | — |
| 3 | `node-02` · console | 5702 | — |
| 4 | `node-03` · server | 5703 | <https://127.0.0.1:8083/> |

**If your two consoles are already running** on `127.0.0.1` with these ports, keep them open and go to [terminal 4](#terminal-4--add-the-server). Use the same authority to create the third invitation. If the first profile was created without `--node node-01`, it appears under the name `founder`.

### Prepare the terminals

Use a JDK 25 and launchers that offer `legio cluster --help`. From the sources, run the Gradle command of the [preparation](#prepare-the-machines) once only. In each terminal, from the root of the repository, add the launchers to the search path if needed.

```sh
export PATH="$PWD/legio-cli/build/install/legio/bin:$PWD/legio-console/build/install/legio-console/bin:$PWD/legio-server/build/install/legio-server/bin:$PATH"
```

For a new trial, choose a private folder that does not exist yet. This scenario uses a single account for a local demo. In production, [isolate the authority](#1-create-the-cluster-and-start-its-authority) from the members. Run these two lines again in each terminal. If you already have an authority, keep its current path (`$HOME/.legio-trust` by default) and adapt the paths of the profiles.

```sh
export DEMO="$HOME/legio-demo-local"
export LEGIO_AUTHORITY_DIR="$DEMO/authority"
```

### Terminal 1 — create and start the authority

If `legio cluster init` prints `Required: --host`, give the address of the authority with `--host` and the folder of the first profile with `--out`. Run these commands once only.

```sh
mkdir -m 700 "$DEMO"
legio cluster init --host 127.0.0.1 --node node-01 --out "$DEMO/node-01"
```

Then start the authority. Open the private link printed in the terminal and keep the process running for the whole trial.

```sh
legio-console --trust-admin
```

### Terminal 2 — start the first member

The first member is already approved. The commands of this demo restrict the transport between members to the loopback interface and use explicit addresses for discovery.

```sh
LEGIO_TRUST_DIR="$DEMO/node-01" LEGIO_BIND_ADDRESS=127.0.0.1 \
  LEGIO_PORT=5701 LEGIO_MULTICAST=false legio-console --data
```

### Terminal 3 — invite the second member

```sh
legio cluster invite node-02 --host 127.0.0.1 --out "$DEMO/node-02.invite"
legio cluster join --invite-file "$DEMO/node-02.invite" --out "$DEMO/node-02"
```

While `join` waits, compare its SHA-256 fingerprint with the one of the request on the **Trusted Nodes** page. If they match, click **Approuver**. Wait for the confirmation in the terminal, then start the second console.

```sh
LEGIO_TRUST_DIR="$DEMO/node-02" LEGIO_BIND_ADDRESS=127.0.0.1 \
  LEGIO_PORT=5702 LEGIO_SEEDS=127.0.0.1:5701 legio-console --data
```

### Terminal 4 — add the server

**If your two consoles are already running**, keep the same `LEGIO_AUTHORITY_DIR` as in terminal 1. For example, for profiles `~/node-01` and `~/node-02` and the default authority, type `export DEMO="$HOME"` in this new terminal. The third profile will be created in `~/node-03`. Check that `legio cluster nodes` lists the two approved members. If you followed the previous steps, keep the variables of the demo.

```sh
legio cluster invite node-03 --host 127.0.0.1 --out "$DEMO/node-03.invite"
legio cluster join --invite-file "$DEMO/node-03.invite" --out "$DEMO/node-03"
```

Check the fingerprint of **node-03** and approve the request as for **node-02**. Once the profile is installed, create an operator token **once only**. This token gives access to the server’s API. The certificate of the profile is used for the communication between members.

```sh
(umask 077; set -C; openssl rand -hex 32 > "$DEMO/node-03/http.token")
```

Start the server and give the second member as the contact point. The profile turns HTTPS on. `LEGIO_BIND_ADDRESS` restricts the cluster transport, but the server listens on all interfaces for the HTTPS API. Keep this trial to a private network and filter port 8083 if needed.

```sh
LEGIO_TRUST_DIR="$DEMO/node-03" LEGIO_BIND_ADDRESS=127.0.0.1 \
  LEGIO_PORT=5703 LEGIO_SEEDS=127.0.0.1:5702 \
  LEGIO_HTTP_PORT=8083 LEGIO_HTTP_TOKEN_FILE="$DEMO/node-03/http.token" \
  legio-server
```

### Check the three members and read a value over HTTPS

In the first Legio console, wait until `members` lists the three ports, then write a value.

```text
members
put test cle bonjour
```

In the second console, type `get test cle`. You must read `bonjour`.

In another terminal of the Mac, set the `DEMO` variable again. The browser may report an unknown authority. To verify the certificate without disabling the TLS check, convert the public certificate of the authority to the PEM format and give it to `curl`. The token goes through standard input.

```sh
openssl x509 -inform DER -in "$DEMO/node-03/ca.der" -out "$DEMO/node-03/ca.pem"
printf 'Authorization: Bearer %s\n' "$(cat "$DEMO/node-03/http.token")" |
  curl -fsS --cacert "$DEMO/node-03/ca.pem" -H @- https://127.0.0.1:8083/maps/test/cle
```

The server must return **`bonjour`**. A `401` response points to a token problem. If the TLS connection fails, check that the certificate comes from the right authority and that the address you use matches the one of the invitation.

### Stop and restart

Stop the server with `Ctrl+C`, leave both consoles with `quit`, then stop the authority last. To resume, restore the variables of the terminals and restart only `legio-console --trust-admin`, the two consoles and `legio-server`, in this order. Keep the profiles and the token. Invitations are single-use and expire after ten minutes. Without configured persistence, write the test value again after a full stop.

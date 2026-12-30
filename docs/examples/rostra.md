[Legio guides](../README.md) / Examples · [Français](rostra.fr.md)

<!-- Keep in sync with rostra.fr.md. -->

# Rostra: chat in real time on three nodes

Rostra is a real-time discussion demo: a forum, private messages, polls and files, hosted by three
Legio members. You stop a member and the discussion carries on. Its interface is in French.

Rostra runs from a copy of the repository (`git clone https://github.com/fg1nc/legio.git`). Use the
same Legio revision and a JDK 25 on every machine. The Gradle commands run from the repository root.

| Demonstration | Command from the sources | After `./gradlew devInstall` |
| --- | --- | --- |
| Three members on one machine | `./gradlew demo -Pdemo=rostra` | `legio-demo rostra` |
| One member per machine on the local network | `./gradlew demo -Pdemo=rostra --lan` | `legio-demo rostra --lan` |
| Print the link without opening the browser | `./gradlew demo -Pdemo=rostra --no-browser` | `legio-demo rostra --no-browser` |

The default browser opens as soon as the server answers. The terminal always prints the
**Rostra** address as `http://127.0.0.1:…/`. Each participant opens the one of **their own machine**.
The options combine, for example `legio-demo rostra --lan --no-browser`. On Windows, replace
`./gradlew` with `.\gradlew.bat`. Stop the demo with `Ctrl+C` in the terminal.

## On one machine

1. Run the first command of the table or, in the [gallery](demos.md#local-web-gallery),
   click **Rostra**, **Lancer la démo** then **Ouvrir Rostra**. The gallery lets you choose
   when to open it and stops the session after 30 minutes.
2. The arrow next to **Messages privés** opens another profile in a new tab.
   The three **Démo** profiles answer private messages automatically. To start from an empty forum,
   set `LEGIO_ROSTRA_EMPTY=true` in the environment before the launch.
3. Click **A**, **B** or **C** to change the member the tab uses. In **Gérer les nœuds**,
   stop the active member, read the conversation again, then restart it.

The three TCP members run in the same JVM, with one backup copy. This mode stays isolated from
the network. The `-Pdemo=all` mode checks the recovery automatically and then ends.

## On three machines of the local network

Use a trusted network. The demo keeps its HTTP interface on the loopback interface.
Only the Legio members talk to each other across the machines. The secret authenticates the members.
Without TLS, the traffic between them is not encrypted. The `LEGIO_TLS_*` settings are available
to [set up TLS](../reference/security.md#sécurité). Keep this demo for made-up data.

**With [Trusted Nodes](../guides/trusted-nodes.md)**, give each machine a different approved
profile. On each machine, set `LEGIO_TRUST_DIR` to the path of the local profile and run
`legio-demo rostra --lan`. Leave the authority running. The links between the machines use mTLS.
The next two steps are for the manual mode.

**1. Generate a single secret for the three machines.** Use one of the following commands on the
first machine and share the value over a private channel. Use a secret made for this session,
different from the one of any other cluster.

On macOS or Linux with OpenSSL

```bash
openssl rand -base64 32
```

On Windows PowerShell

```powershell
$bytes = New-Object byte[] 32
$rng = [System.Security.Cryptography.RandomNumberGenerator]::Create()
$rng.GetBytes($bytes)
$rng.Dispose()
[Convert]::ToBase64String($bytes)
```

**2. Start Rostra on the three machines.** In each terminal, paste the same value at the prompt.
Start with the first machine, then start the two others.

On macOS or Linux with Bash or Zsh

```bash
printf 'Shared secret: '
read -rs LEGIO_CLUSTER_SECRET
printf '\n'
export LEGIO_CLUSTER_SECRET
./gradlew demo -Pdemo=rostra --lan
```

On Windows PowerShell

```powershell
$secret = Read-Host "Shared secret" -AsSecureString
$env:LEGIO_CLUSTER_SECRET = [System.Net.NetworkCredential]::new('', $secret).Password
.\gradlew.bat demo -Pdemo=rostra --lan
```

**3. Check the demo.** In **Cluster Legio**, wait for **3 nœuds en ligne** and check the
addresses in **Détails du réseau**. **Ici** is the local member. The forum starts empty.
Each person can change their name and portrait at the bottom left.

- The first machine writes in **Général**. The second creates a poll and the third votes.
- The first sends a file privately to the second. Check that the third does not see this
  conversation in its interface.
- When the replication is up to date, close the third member with `Ctrl+C`. Check that the two
  others keep talking. Start the third again and find the public thread.
  In LAN mode, each machine controls its own member only.

**If a machine stays alone**, check the secret and the network permissions of Java, in particular
**Local Network** on macOS. Multicast uses **UDP 54327** by default. Between the machines, allow
the **TCP** port shown on the **Nœud Legio** line (5701 by default, then the next free port).
The HTTP port of Rostra stays private. A guest Wi-Fi may forbid any direct communication
between its clients.

If only multicast is blocked, leave the first member running and start the others again with its
**Nœud Legio** address. Replace the example address and keep the same secret.

```bash
export LEGIO_SEEDS=192.168.1.10:5701
./gradlew demo -Pdemo=rostra --lan
```

```powershell
$env:LEGIO_SEEDS = '192.168.1.10:5701'
.\gradlew.bat demo -Pdemo=rostra --lan
```

If the machine announces a VPN address, set `LEGIO_PUBLIC_ADDRESS` to its own LAN address.
To go back to the default multicast, remove `LEGIO_SEEDS` and any explicit `LEGIO_MULTICAST`
setting. After the demo, close the terminal or clear the environment variables of the session.

**Limits.** Each conversation keeps at most 100 messages in memory. Each process accepts up to
32 MiB of files in total, with 2 MiB at most per attachment. The profiles are temporary and have
no password. Stopping the last member erases the data.

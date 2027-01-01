# Security policy

[Français](SECURITY.fr.md)

<!-- Keep in sync with SECURITY.fr.md. -->

## Report a vulnerability

Please do not open a public issue for a security problem.

Use **[Report a vulnerability](https://github.com/fg1nc/legio/security/advisories/new)** on GitHub
(Security tab of the repository, then Advisories). The report stays private between you and the
maintainers until a fix is published.

A useful report says:

- the Legio version, and how the member runs (embedded in an application, `legio-server`, Docker image, Helm chart);
- the settings that matter (cluster secret, TLS, HTTP tokens, Trusted Nodes);
- the steps to reproduce, and what an attacker gains.

## Supported versions

Legio is in public beta. Security fixes go into the next release of the latest published version
line, listed in the [changelog](CHANGELOG.md). Older versions receive no fix.

## What Legio protects, and what it does not

- **Cluster members trust each other.** A member can run code on its peers. Whoever holds the cluster
  secret, or an approved Trusted Nodes profile, has access to all the data. A report that starts from
  a legitimate member is therefore not a vulnerability.
- **The cluster port listens on `127.0.0.1` by default.** Beyond one machine, set the same `LEGIO_CLUSTER_SECRET`
  on every member and turn on TLS. Without TLS, the traffic between members is not encrypted.
- **The HTTP API of `legio-server` has its own address.** Without HTTP access control, it listens on `127.0.0.1`.
  With a token, or an extension that signs users in, it listens on every interface. `LEGIO_HTTP_BIND_ADDRESS`
  chooses another address. The Docker image and the Helm chart set it to `0.0.0.0`: give them a token, or control who
  reaches the port.
- **`docker/quickstart.yaml` is for a local trial.** Its default cluster secret is public and its HTTP
  API takes no token. Do not expose its ports to another machine as they are.
- **HTTP clients** are limited by tokens and per-map rights when the server is configured with them.

The [security reference](docs/reference/security.md) gives the settings for the cluster
secret, TLS, HTTP tokens and value encryption. The [Trusted Nodes guide](docs/guides/trusted-nodes.md)
shows how to approve and revoke members.

[Legio guides](../README.md) / Examples · [Français](http-clients.fr.md)

<!-- Keep in sync with http-clients.fr.md. -->

# Call Legio over HTTP from six languages

An application reads and changes the entries of a map of strings with a plain HTTP library, with
no JVM on the client side. The repository provides a standalone example in Python, Go, JavaScript,
C#, Ruby and Swift, and a Python library. Each example writes `Paris` followed by a line feed
under a unique key of the map `cities`, checks the value, removes the entry and prints `Legio v1 OK`.

## 1. Start a cluster

Start the two servers of the [first cluster](../guides/getting-started.md). The API of this trial
needs no token.

```sh
curl -fsSLO https://raw.githubusercontent.com/fg1nc/legio/main/docker/quickstart.yaml
docker compose -f quickstart.yaml up -d --wait
```

## 2. Run an example

From a copy of the repository (`git clone https://github.com/fg1nc/legio.git`), choose the command
for your language. The examples use the standard library only.

```sh
python3 -I clients/example.py
go run clients/example.go
node clients/example.mjs  # Node.js 20+
dotnet run --file clients/example.cs  # .NET SDK 10+
ruby clients/example.rb
swift clients/example.swift  # macOS 13+, Swift 6
```

| Variable of the examples | Default | Role |
| --- | --- | --- |
| `LEGIO_URL` | `http://127.0.0.1:8080` | HTTP or HTTPS origin of the server, without a path |
| `LEGIO_HTTP_TOKEN` | unset | Client token to send in `Authorization: Bearer <token>` |

To go through the second server, run `export LEGIO_URL=http://127.0.0.1:8081`.

## 3. With the Python library

From the repository root, with Python 3.10+, install the local package then run
[the example](https://github.com/fg1nc/legio/blob/main/clients/example_client.py).

```sh
python3 -m venv .venv
.venv/bin/python -m pip install ./clients/python
.venv/bin/python -I clients/example_client.py
```

The client handles authentication, encoding and HTTP statuses. Here is how to read an entry.

```python
import os
from legio_client import Legio

client = Legio(os.getenv("LEGIO_URL", "http://127.0.0.1:8080"), token=os.getenv("LEGIO_HTTP_TOKEN"))
city = client.get("cities", "FR")  # None when the key is absent
```

For the features of the Java HTTP client, import
[`Nuntius`](../../clients/python/README.md#nuntius) from the same package. For example,
`client.map("cities").remove("FR")` returns the removed value. The v1 `Legio` client
returns a boolean from `delete`.

## 4. With a restricted account

A server can reserve each map for given accounts. Start a test server with an account that can
read and write the map `cities` only. The `legio-server` launcher comes from the
[release archives](../guides/getting-started.md#without-docker). From a copy of the repository,
`./gradlew :legio-server:run` replaces it.

```sh
(umask 077 && openssl rand -hex 32 > demo.token) || exit 1
LEGIO_MULTICAST=false LEGIO_HTTP_PORT=8090 LEGIO_HTTP_CLIENTS="demo:$(cat demo.token):rw=cities" legio-server
```

In another terminal, give the address and the token to the examples.

```sh
export LEGIO_URL=http://127.0.0.1:8090
export LEGIO_HTTP_TOKEN="$(cat demo.token)"
python3 -I clients/example.py
```

Without the token, the same example fails with HTTP 401. With this token, a map other than
`cities` answers HTTP 403. Use a unique token outside this demonstration and HTTPS for remote
connections.

After the test, stop the server, delete `demo.token` and run `unset LEGIO_HTTP_TOKEN LEGIO_URL`
in the client terminal.

## Next steps

The [HTTP v1 contract](https://github.com/fg1nc/legio/blob/main/clients/README.md) (in French) describes the encoding of keys, the
statuses, the errors, the tokens and the per-request consistency. The
[OpenAPI contract](https://github.com/fg1nc/legio/blob/main/clients/openapi.yaml) gives it in a
form a tool can read.

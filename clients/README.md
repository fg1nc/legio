<!-- Keep in sync with README.fr.md. -->

# Legio HTTP v1

[Français](README.fr.md)

An application can read and change an entry of a string map from
any member that exposes `legio-server`. The client only needs
an HTTP library. In Python, use [legio-client](python/README.md)
to work with entries without building the requests. For a direct integration,
see the [OpenAPI contract](openapi.yaml) or the standalone examples in
[Python](example.py), [Go](example.go), [JavaScript](example.mjs), [C#](example.cs),
[Ruby](example.rb) and [Swift](example.swift). This page describes the contract.

## Try it

The [HTTP clients](../docs/examples/http-clients.md) page runs the six examples and the Python
library against a local cluster, with or without a token.

## Tokens and rights

A client sends its token in `Authorization: Bearer <token>`. On the server side, `LEGIO_HTTP_TOKEN` sets the operator token, with full
access. Keep the environments separate. Declare the limited accounts with
`LEGIO_HTTP_CLIENTS`. Without these two settings, the server allows anonymous
access, but only from its own machine, unless `LEGIO_HTTP_BIND_ADDRESS`
opens it. A `read=cities` authorization is enough for GET, `rw=cities` covers all three methods. The server compares the decoded name with the rights of the account.

## Consistency per request

The optional `X-Legio-Consistency` header accepts `ONE`, `QUORUM`, `ALL` or `AVAILABLE`. The server
returns the requested level in the same header. With an older server, check that the header is present before you
rely on the threshold. An unknown level gives HTTP 400. If the threshold
cannot be reached, HTTP 503 can follow a partial write. See the
[thresholds and guarantees](../docs/reference/maps.md#consistency-per-operation).

## Contract on the network

`/v1/maps/{name}/entries/{key}` designates an entry. There are no query
parameters. Encode **each segment separately** in UTF-8, then percent-encode it.
A space gives `%20`, a slash `%2F`, a plus sign `%2B` (a
literal `+` also stays a plus). The server splits the path before it decodes it,
only once. The literal key `%2F` is therefore written `%252F`. Configure
any proxies to preserve the raw path. Empty segments,
`.`, `..`, ISO control characters and map names that start with `__legio`
are forbidden.

The server counts the UTF-8 bytes of the decoded key, for example two for `%C3%A9`.
The inclusive limit `LEGIO_HTTP_MAX_KEY_BYTES` is 389,120 by default. The HTTP server
of the JDK and the proxies can refuse the encoded URL with its
headers earlier, before Legio can return a JSON error.

```sh
entry="$LEGIO_URL/v1/maps/cities/entries/Paris%20%2B%20Lyon"
auth="Authorization: Bearer $LEGIO_HTTP_TOKEN"
curl -i -H "$auth" -H 'Content-Type: text/plain; charset=utf-8' -X PUT --data-binary 'France' "$entry"
curl -i -H "$auth" "$entry"
curl -i -H "$auth" -X DELETE "$entry"
```

| Method | Request body | Success |
| --- | --- | --- |
| PUT | Raw UTF-8 string, from 0 to 1,048,576 bytes | 201 without a body on creation, 200 with the previous value on replacement |
| GET | None | 200 with the exact value, even if empty |
| DELETE | None | 200 with the deleted value |

The type of the strings is `text/plain; charset=utf-8`. PUT always interprets
the body as UTF-8. There is no JSON conversion, and no line break is added or
removed. An empty string gives HTTP 200 with zero bytes. PUT and DELETE
return the previous value of the atomic mutation. An incompatible type
gives 409 and leaves the entry intact.

On PUT, the optional `X-Legio-Ttl-Millis` header gives a duration in
milliseconds. Zero disables expiration. Without this header, the duration of
the map applies. Upgrade the server and the clients together.

## Errors and compatibility

Handle the HTTP status first. Application errors contain a
JSON object such as `{"error":"not_found"}`. An HTTP transport error
or a malformed URI can produce a response without JSON.

| Status | `error` field | Meaning |
| --- | --- | --- |
| 400 | `invalid_request` | Forbidden segment, invalid parameter or invalid UTF-8 |
| 401 | None | Missing or invalid token |
| 403 | `Forbidden` | Insufficient rights on the map |
| 404 | `not_found` | Key absent on a GET or DELETE |
| 404 | `unknown_resource` | Unknown path under `/v1/` |
| 405 | `method_not_allowed` | See the `Allow` header |
| 409 | `not_a_string` | GET, PUT or DELETE on a value of another type, or of a class unknown to the server |
| 413 | `value_too_large` | PUT limit exceeded |
| 414 | `key_too_large` | Decoded key too long, entry unchanged |
| 500 | `internal_error` | Unexpected failure of the server, outcome of a mutation unknown |
| 503 | `unknown_outcome` | Mutation perhaps applied, do not replay automatically |
| 503 | `unavailable` | Operation refused, nothing was written: it can be done again |

After a lost connection, a timeout, a 500 or a 503 `unknown_outcome`, a
write may already have taken effect. Read the key again before you decide to send a mutation again,
especially if several clients write. v1 keeps the guarantees of the
distributed map and provides no deduplication identifier.

Compatible additions stay under `/v1/`. Ignore unknown headers and JSON
fields, and treat an unknown status as an unexpected response.
A breaking change of the contract requires another version prefix. The historical
routes of Nuntius and those of the console stay independent. However,
`/map-ops/`, `/maps/` and `/replicated/` return these same error
codes. A write of several entries, such as `/map-ops/<map>/putAll`, answers
`unknown_outcome` as soon as it fails on the way, because a part may have been written.

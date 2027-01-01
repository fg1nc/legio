[Legio guides](../README.md) · [Français](observatory-views.fr.md)

<!-- Keep in sync with observatory-views.fr.md. -->

# Add a view to Legio Observatory

The page of `legio-console --ui` and the page of `legio-server` accept the same optional local modules.
Without configuration, no additional view is loaded. The built-in functions stay independent of the modules.

## Installation

Set `LEGIO_OBSERVATORY_VIEWS` to the absolute paths of the authorized JARs, separated by
`:` on Unix and `;` on Windows. Restart the host concerned after you add, replace or remove a JAR.

**Install only trusted modules.** The Java code runs with the permissions of the process,
can read the requests of the user, and its JavaScript runs in the origin of the page.
Protect the JARs and their folders against changes. The separate class loader limits class conflicts
without isolating the permissions. The files are not downloaded from another member.

The console uses its local session. The server requires an authenticated operator, even on the loopback interface.
A missing, malformed or unavailable module must not make the rest of the interface unreachable.

## Contract version 1

Provide a self-contained JAR with no `Class-Path` entry, with a manifest like this one.

```text
Manifest-Version: 1.0
Observatory-View: example
Observatory-Handler: org.example.ViewHandler
```

The identifier starts with a lowercase ASCII letter, then accepts lowercase letters, digits and hyphens,
up to 48 characters. The first valid module for an identifier is kept.
The public handler implements `com.sun.net.httpserver.HttpHandler` with a public constructor without arguments.
The parent of the class loader is the platform class loader. Use the JDK APIs. Plan for concurrent requests.

- `GET /api/observatory/views` returns `{"version":1,"views":["example"]}`.
- `GET /api/observatory/views/example/view.js` serves the ES module found at the root of the JAR (512 KiB maximum).
- `GET /api/observatory/views/example/<name>` is passed to the handler. The name follows the identifier rules.
  Validate every path and parameter, limit the responses and apply the required rights on every request.

The file `view.js` exports a synchronous factory. Minimal example that uses the components of the page.

```js
export function create({ h, page, request }) {
  return {
    section: "events",
    title: "Exemple",
    async available() { return (await request("status")).ready === true; },
    view() { return page(null, h("p", {}, "Service disponible")); }
  };
}
```

The section is the first route of the group (`cluster`, `members`, `partitions`, `maps`, `datasets`, `events`).
The fragment is `#view-example`. The `request` function reads the JSON of a route of the module through the existing session.
The functions `h`, `page` and `num` build an element, a page and a formatted number. Keep the element
between the calls to `view()` to preserve the input during the refreshes.
The optional check `available()` runs at load time and every 30 seconds on the visible page.
Return `false` when the view must not be offered. Let a failed request throw: the view is installed, but its service does not answer.

| Result | What the page does |
| --- | --- |
| `true` | Shows the tab and the element of `view()`. |
| An error, or no answer in 10 seconds | Keeps the tab. Names the error above the element of `view()` and tries again every 30 seconds, or at once with the button « Réessayer ». |
| An error with the status 401 or 403 | Same message, but the element of `view()` leaves the page. |
| `false`, or a view that the host no longer lists | Removes the tab and calls `dispose()` if it is provided. |

An error of `request` carries the HTTP status in `status`. Its message is the `error` field of the JSON response: write the cause there.
Use `dispose()` to cancel the requests and clear the results.
The display check never replaces the authorization on the server side.

### Name an edition

A module that distributes an edition of Legio can present it on the page **À propos** and at the foot of the menu.
Add an optional function `about()` to the object of the view.

```js
about() {
  return {
    name: "Legio Example", version: "1.2.0", built: "2027-01-01T09:20:41Z", image: "banner",
    facts: [["Licence", "Active"]], links: [["Documentation", "https://docs.example.org/"]]
  };
}
```

`name` and `version` are required. `built` is an ISO 8601 date. `image` is the name of a route of the module, which answers
with the image, 1856 × 736 pixels. `facts` and `links` are pairs of strings. A link starts with `https://` or `#`.
The page calls `about()` at each refresh: answer from memory, with `null` as long as nothing is known. The first view that
answers is shown.

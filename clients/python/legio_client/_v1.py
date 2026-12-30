"""Legio HTTP v1 string maps preserve every byte of the value."""

from __future__ import annotations

from ._http import _HEADER, Consistency, LegioError, Transport, _error_code, _segment


_TTL = "X-Legio-Ttl-Millis"
_MAX_IDLE = "X-Legio-Max-Idle-Millis"


def _ttl(millis: int) -> str:
    if type(millis) is not int or not 0 <= millis < 2**63:
        raise ValueError("Invalid TTL")
    return str(millis)


def _idle(millis: int) -> str:
    if type(millis) is not int or not 0 <= millis < 2**63:
        raise ValueError("Invalid max idle")
    return str(millis)


class EntryTransport(Transport):
    def _entry(
        self,
        method: str,
        name: str,
        key: str,
        consistency: Consistency | None,
        value: str | None = None,
        ttl_millis: int | None = None,
    ) -> str | None:
        path = f"/v1/maps/{_segment(name)}/entries/{_segment(key)}"
        if name.isspace() or name.startswith("__legio"):
            raise ValueError("Reserved map name")
        headers = {}
        body = None
        if method == "PUT":
            if not isinstance(value, str):
                raise TypeError("Expected a string value")
            body = value.encode("utf-8")
            headers["Content-Type"] = "text/plain; charset=utf-8"
        if ttl_millis is not None:
            headers[_TTL] = _ttl(ttl_millis)
        if consistency is not None:
            if consistency not in ("ONE", "QUORUM", "ALL", "AVAILABLE"):
                raise ValueError("Unknown consistency level")
            headers[_HEADER] = consistency

        with self._open(method, path, body, headers=headers) as response:
            data = response.read()
            if response.status != 200 and not (method == "PUT" and response.status == 201):
                code = _error_code(data)
                if not (
                    method in ("GET", "DELETE") and response.status == 404 and code == "not_found"
                ):
                    raise LegioError(response.status, code, data)
            if consistency is not None and response.getheader(_HEADER) != consistency:
                raise LegioError(response.status, "consistency_not_confirmed")
            return data.decode("utf-8") if response.status == 200 else None


class Legio(EntryTransport):
    """Client of the versioned HTTP v1 protocol."""

    def get(self, name: str, key: str, *, consistency: Consistency | None = None) -> str | None:
        """Return the exact string (including an empty string), or None if absent."""
        return self._entry("GET", name, key, consistency)

    def put(
        self, name: str, key: str, value: str, *, consistency: Consistency | None = None,
        ttl_millis: int | None = None,
    ) -> str | None:
        """Return the previous string or None on creation."""
        return self._entry("PUT", name, key, consistency, value, ttl_millis)

    def remove(self, name: str, key: str, *, consistency: Consistency | None = None) -> str | None:
        """Return the removed string or None if absent."""
        return self._entry("DELETE", name, key, consistency)

    def delete(self, name: str, key: str, *, consistency: Consistency | None = None) -> bool:
        """Return True if deleted, False if already absent."""
        return self.remove(name, key, consistency=consistency) is not None

"""Small Legio v1 client using only Python's standard library."""

import os
from http.client import HTTPConnection, HTTPSConnection
from urllib.parse import quote, urlsplit
from uuid import uuid4


def entry(method, name, key, value=None):
    base = urlsplit(os.getenv("LEGIO_URL", "http://127.0.0.1:8080"))
    connection = {"http": HTTPConnection, "https": HTTPSConnection}[base.scheme]
    path = f"/v1/maps/{quote(name, safe='')}/entries/{quote(key, safe='')}"
    headers = {"Content-Type": "text/plain; charset=utf-8"}
    token = os.getenv("LEGIO_HTTP_TOKEN")
    if token:
        headers["Authorization"] = "Bearer " + token
    http = connection(base.hostname, base.port, timeout=15)
    try:
        body = value.encode("utf-8") if value is not None else None
        http.request(method, path, body, headers)
        response = http.getresponse()
        data = response.read().decode("utf-8")
        if response.status != 200 and not (method == "PUT" and response.status == 201):
            raise RuntimeError(f"{method} returned HTTP {response.status}")
        return data
    finally:
        http.close()


if __name__ == "__main__":
    key = "été + /?" + str(uuid4())
    value = "Paris\n"
    entry("PUT", "cities", key, value)
    if entry("GET", "cities", key) != value:
        raise RuntimeError("Incorrect value")
    entry("DELETE", "cities", key)
    print("Legio v1 OK")

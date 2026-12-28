"""Install with python -m pip install ./clients/python before running."""

import os
from uuid import uuid4

from legio_client import Legio

client = Legio(
    os.getenv("LEGIO_URL", "http://127.0.0.1:8080"),
    token=os.getenv("LEGIO_HTTP_TOKEN"),
)
key = "été + /?" + str(uuid4())
value = "Paris\n"
client.put("cities", key, value)
try:
    if client.get("cities", key) != value:
        raise RuntimeError("Incorrect value")
finally:
    if client.remove("cities", key) != value:
        raise RuntimeError("Incorrect previous value")
if client.get("cities", key) is not None:
    raise RuntimeError("Key still present after deletion")
print("Legio v1 OK")

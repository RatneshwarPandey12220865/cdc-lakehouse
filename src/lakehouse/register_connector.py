"""Create or update the Debezium connector, then wait until it is running."""

import json
import os
import sys
import time
from pathlib import Path

import requests

CONNECT_URL = os.environ.get("CONNECT_URL", "http://localhost:8083")
CONFIG = Path(os.environ.get("CONNECTOR_CONFIG", "connect/shop-connector.json"))


def main() -> int:
    url = f"{CONNECT_URL}/connectors/shop"
    # PUT creates or updates, so running this twice is safe.
    response = requests.put(f"{url}/config", json=json.loads(CONFIG.read_text()), timeout=30)
    if not response.ok:
        print(response.text, file=sys.stderr)
        return 1
    for _ in range(60):
        status = requests.get(f"{url}/status", timeout=10)
        tasks = status.json().get("tasks", []) if status.ok else []
        if any(t["state"] == "FAILED" for t in tasks):
            print(tasks[0].get("trace", "the task failed"), file=sys.stderr)
            return 1
        if tasks and all(t["state"] == "RUNNING" for t in tasks):
            print("connector is running")
            return 0
        time.sleep(1)
    print("the connector did not start within 60 seconds", file=sys.stderr)
    return 1


if __name__ == "__main__":
    sys.exit(main())

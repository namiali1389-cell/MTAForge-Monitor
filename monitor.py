
import os
import json
import socket
import requests
from datetime import datetime, timezone
from concurrent.futures import ThreadPoolExecutor, as_completed

REDIS_URL = os.environ["UPSTASH_REDIS_REST_URL"].rstrip("/")
REDIS_TOKEN = os.environ["UPSTASH_REDIS_REST_TOKEN"]
REDIS_KEY = "mtaforge:servers:iran"

TIMEOUT = 3
RETRIES = 2
MAX_WORKERS = 20


def redis_command(*args):
    url = REDIS_URL + "/" + "/".join(
        requests.utils.quote(str(arg), safe="") for arg in args
    )

    response = requests.get(
        url,
        headers={"Authorization": f"Bearer {REDIS_TOKEN}"},
        timeout=20
    )
    response.raise_for_status()

    result = response.json()

    if result.get("error"):
        raise RuntimeError(result["error"])

    return result.get("result")


def check_server(server):
    address = server.get("address", "")

    try:
        host, port = address.rsplit(":", 1)
        query_port = int(port) + 123

        for attempt in range(RETRIES):
            try:
                with socket.socket(
                    socket.AF_INET, socket.SOCK_DGRAM
                ) as sock:
                    sock.settimeout(TIMEOUT)
                    sock.sendto(b"s", (host, query_port))
                    response, _ = sock.recvfrom(65535)

                if response.startswith(b"EYE1"):
                    return "online"

                return "unknown"

            except socket.timeout:
                if attempt == RETRIES - 1:
                    return "offline"

            except OSError as error:
                print(f"Network error for {address}: {error}")
                return "unknown"

    except (ValueError, OSError) as error:
        print(f"Invalid address {address}: {error}")
        return "unknown"

    return "unknown"


def main():
    print("MTAForge Monitor started")

    raw = redis_command("GET", REDIS_KEY)

    if not raw:
        print("No saved servers found.")
        return

    servers = json.loads(raw)

    if not isinstance(servers, list):
        raise ValueError("Redis server data is not a list")

    checked_at = datetime.now(timezone.utc).isoformat()

    with ThreadPoolExecutor(max_workers=MAX_WORKERS) as executor:
        tasks = {}

        for server in servers:
            if server.get("manualStatus") == "maintenance":
                server["status"] = "maintenance"
                server["checkedAt"] = checked_at
                continue

            if not server.get("address"):
                continue

            tasks[executor.submit(check_server, server)] = server

        for future in as_completed(tasks):
            server = tasks[future]
            result = future.result()

            if result == "online":
                server["status"] = "online"
                server.pop("checkError", None)

            elif result == "offline":
                server["status"] = "offline"
                server.pop("checkError", None)

            else:
                server["checkError"] = "No valid ASE response"
                print(
                    "Unknown status; keeping previous status:",
                    server.get("address")
                )

            server["checkedAt"] = checked_at

            print(
                server.get("address"),
                "=>",
                server.get("status", "unknown")
            )

    redis_command(
        "SET",
        REDIS_KEY,
        json.dumps(servers, ensure_ascii=False)
    )

    print("MTAForge Monitor finished.")


if __name__ == "__main__":
    main()

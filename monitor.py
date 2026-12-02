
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
MAX_WORKERS = 20
OFFLINE_THRESHOLD = 3


def redis_command(*args):
    url = REDIS_URL + "/" + "/".join(
        requests.utils.quote(str(arg), safe="")
        for arg in args
    )

    response = requests.get(
        url,
        headers={"Authorization": f"Bearer {REDIS_TOKEN}"},
        timeout=20
    )

    response.raise_for_status()
    data = response.json()

    if data.get("error"):
        raise RuntimeError(data["error"])

    return data.get("result")


def check_server(server):
    try:
        host, port = server["address"].rsplit(":", 1)
        query_port = int(port) + 123

        with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as sock:
            sock.settimeout(TIMEOUT)
            sock.sendto(b"s", (host, query_port))
            response, _ = sock.recvfrom(65535)

        if response.startswith(b"EYE1"):
            return "online"

        return "unknown"

    except socket.timeout:
        return "offline"

    except Exception as error:
        print(f"Check error for {server.get('address')}: {error}")
        return "unknown"


def main():
    print("MTAForge Monitor started")

    raw = redis_command("GET", REDIS_KEY)

    if not raw:
        print("No saved servers found.")
        return

    servers = json.loads(raw)

    if not isinstance(servers, list):
        raise ValueError("Invalid server list in Redis")

    checked_at = datetime.now(timezone.utc).isoformat()

    tasks = {}

    with ThreadPoolExecutor(max_workers=MAX_WORKERS) as executor:

        for server in servers:

            if server.get("manualStatus") == "maintenance":
                server["status"] = "maintenance"
                continue

            # سرورهای حاضر در فهرست رسمی آنلاین هستند.
            # برای آن‌ها نیازی به UDP نیست.
            if server.get("listed") is True:
                server["status"] = "online"
                server["failureCount"] = 0
                continue

            if not server.get("address"):
                continue

            tasks[
                executor.submit(check_server, server)
            ] = server

        for future in as_completed(tasks):
            server = tasks[future]
            result = future.result()

            server["monitorCheckedAt"] = checked_at

            if result == "online":
                server["status"] = "online"
                server["failureCount"] = 0

            elif result == "offline":
                failures = int(server.get("failureCount", 0)) + 1
                server["failureCount"] = failures

                if failures >= OFFLINE_THRESHOLD:
                    server["status"] = "offline"
                else:
                    server["status"] = "not_listed"

            else:
                # خطای نامشخص را آفلاین حساب نمی‌کنیم.
                server["status"] = server.get(
                    "status", "not_listed"
                )

            print(
                server.get("address"),
                "=>",
                server.get("status"),
                "| failures:",
                server.get("failureCount", 0)
            )

    redis_command(
        "SET",
        REDIS_KEY,
        json.dumps(servers, ensure_ascii=False)
    )

    print("MTAForge Monitor finished successfully.")


if __name__ == "__main__":
    main()

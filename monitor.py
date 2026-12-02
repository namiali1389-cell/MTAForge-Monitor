
import os
import json
import socket
import requests
from datetime import datetime, timezone
from concurrent.futures import ThreadPoolExecutor, as_completed

REDIS_URL = os.environ["UPSTASH_REDIS_REST_URL"].rstrip("/")
REDIS_TOKEN = os.environ["UPSTASH_REDIS_REST_TOKEN"]
REDIS_KEY = "mtaforge:servers:iran"

def redis_command(*args):
    url = REDIS_URL + "/" + "/".join(
        requests.utils.quote(str(x), safe="") for x in args
    )
    response = requests.get(
        url,
        headers={"Authorization": f"Bearer {REDIS_TOKEN}"},
        timeout=20
    )
    response.raise_for_status()
    data = response.json()

    if data.get("error"):
        raise Exception(data["error"])

    return data.get("result")

def check_server(server):
    address = server.get("address", "")

    try:
        host, port = address.rsplit(":", 1)
        port = int(port) + 123

        with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as sock:
            sock.settimeout(3)
            sock.sendto(b"s", (host, port))
            data, _ = sock.recvfrom(2048)

        return bool(data)

    except Exception as error:
        print(f"Check failed for {address}: {error}")
        return False

def main():
    print("MTAForge Monitor started")

    raw = redis_command("GET", REDIS_KEY)

    if not raw:
        print("No saved servers found.")
        return

    servers = json.loads(raw)
    checked_at = datetime.now(timezone.utc).isoformat()

    with ThreadPoolExecutor(max_workers=20) as executor:
        tasks = {
            executor.submit(check_server, server): server
            for server in servers
            if server.get("address")
            and server.get("manualStatus") != "maintenance"
        }

        for future in as_completed(tasks):
            server = tasks[future]

            if future.result():
                server["status"] = "online"
            else:
                server["status"] = "offline"

            server["checkedAt"] = checked_at
            print(server["address"], server["status"])

    for server in servers:
        if server.get("manualStatus") == "maintenance":
            server["status"] = "maintenance"
            server["checkedAt"] = checked_at

    redis_command(
        "SET",
        REDIS_KEY,
        json.dumps(servers, ensure_ascii=False)
    )

    print("Monitor finished successfully.")

if __name__ == "__main__":
    main()

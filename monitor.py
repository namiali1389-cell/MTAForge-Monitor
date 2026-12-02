
import os
import time
import json
import socket
import requests
from datetime import datetime, timezone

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

def check_server(address):
    try:
        host, port = address.rsplit(":", 1)
        port = int(port) + 123

        sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        sock.settimeout(4)
        sock.sendto(b"s", (host, port))
        data, _ = sock.recvfrom(2048)
        sock.close()

        return bool(data)
    except Exception:
        return False

def main():
    print("MTAForge Monitor started")

    while True:
        try:
            raw = redis_command("GET", REDIS_KEY)
            servers = json.loads(raw) if raw else []

            for server in servers:
                if server.get("manualStatus") == "maintenance":
                    server["status"] = "maintenance"
                    continue

                online = check_server(server["address"])

                server["status"] = "online" if online else "offline"
                server["checkedAt"] = datetime.now(
                    timezone.utc
                ).isoformat()

                print(server["address"], server["status"])

            redis_command("SET", REDIS_KEY, json.dumps(
                servers, ensure_ascii=False
            ))

        except Exception as error:
            print("Monitor error:", error)

        time.sleep(300)

if __name__ == "__main__":
    main()


"""Wait for HDFS readiness and a registered YARN worker, with a finite deadline."""

import json
import time
from urllib.request import Request, urlopen


def get_json(url):
    request = Request(url, headers={"Accept": "application/json"})
    with urlopen(request, timeout=3) as response:
        return json.load(response)


def main():
    deadline = time.monotonic() + 300
    previous = None
    while time.monotonic() < deadline:
        try:
            info = get_json(
                "http://namenode:9870/jmx?qry=Hadoop:service=NameNode,name=NameNodeInfo"
            )["beans"][0]
            live = len(json.loads(info["LiveNodes"]))
            safe_mode = info["Safemode"]
            nodes = get_json("http://resourcemanager:8088/ws/v1/cluster/nodes")
            workers = (nodes.get("nodes") or {}).get("node", [])
            running = sum(node["state"] == "RUNNING" for node in workers)
            state = f"Live DataNodes: {live}/3; safe mode: {bool(safe_mode)}; YARN workers: {running}"
            if state != previous:
                print(state, flush=True)
                previous = state
            if live == 3 and not safe_mode and running >= 1:
                return
        except (OSError, ValueError, KeyError, IndexError) as error:
            state = str(error)
            if state != previous:
                print(f"Waiting for cluster: {state}", flush=True)
                previous = state
        time.sleep(2)
    raise SystemExit("Cluster did not become ready within 300 seconds")


if __name__ == "__main__":
    main()

"""Lightweight daemon checks; cluster registration is checked separately by init."""

import sys
from urllib.request import urlopen

URLS = {
    "namenode": "http://127.0.0.1:9870/",
    "datanode": "http://127.0.0.1:9864/",
    "resourcemanager": "http://127.0.0.1:8088/cluster",
    "nodemanager": "http://127.0.0.1:8042/node",
}

try:
    with urlopen(URLS[sys.argv[1]], timeout=3) as response:
        if response.status != 200:
            raise RuntimeError(f"HTTP {response.status}")
except Exception as error:
    print(error, file=sys.stderr)
    sys.exit(1)

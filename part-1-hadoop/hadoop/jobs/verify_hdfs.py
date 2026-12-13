"""Verify HDFS bytes and replica placement and print the results."""

import argparse
import hashlib
import json
import math
from pathlib import Path
import re
import shlex
import subprocess
import sys
import tempfile

INPUT = "/part1/input/events.csv"
BLOCK_SIZE = 32 * 1024 * 1024


def run_report(command):
    print("+ " + shlex.join(command), flush=True)
    result = subprocess.run(command, capture_output=True, text=True, timeout=60)
    if result.stderr:
        print(result.stderr, end="", file=sys.stderr, flush=True)
    print(result.stdout, end="", flush=True)
    if result.returncode:
        raise RuntimeError(f"Command failed ({result.returncode}): {result.stderr}")
    return result.stdout


def read_hdfs_hash():
    digest = hashlib.sha256()
    # timeout also bounds a stalled streaming read; stderr cannot fill a pipe.
    with tempfile.TemporaryFile() as errors:
        with subprocess.Popen(
            ["timeout", "120", "hdfs", "dfs", "-cat", INPUT],
            stdout=subprocess.PIPE, stderr=errors,
        ) as process:
            for chunk in iter(lambda: process.stdout.read(1024 * 1024), b""):
                digest.update(chunk)
            if process.wait() != 0:
                errors.seek(0)
                raise RuntimeError(f"HDFS full read failed: {errors.read().decode()}")
    return digest.hexdigest()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--manifest", type=Path, required=True)
    args = parser.parse_args()
    manifest = json.loads(args.manifest.read_text())

    stat = run_report(["hdfs", "dfs", "-stat", "%b %o %r", INPUT])
    size, block_size, replication = map(int, stat.split())
    if size != manifest["size_bytes"] or size < 200_000_000:
        raise RuntimeError("HDFS file size does not match the manifest or the assignment minimum")
    if block_size != BLOCK_SIZE or replication != 3:
        raise RuntimeError(f"Unexpected file settings: block_size={block_size}, replication={replication}")

    report = run_report(["hdfs", "dfsadmin", "-report"])
    if not re.search(r"Live datanodes \(3\)", report):
        raise RuntimeError("Expected exactly three live DataNodes")
    fsck = run_report(["hdfs", "fsck", INPUT, "-files", "-blocks", "-locations"])
    blocks = []
    for match in re.finditer(r"^\s*\d+\.\s+(\S+)\s+len=(\d+)\s+Live_repl=(\d+)\s+\[(.*)\]", fsck, re.MULTILINE):
        block_id, length, live, locations = match.groups()
        addresses = re.findall(r"DatanodeInfoWithStorage\[([^,]+),", locations)
        if int(live) != 3 or len(set(addresses)) != 3:
            raise RuntimeError(f"Block {block_id} does not have three distinct live replicas: {locations}")
        blocks.append({"block_id": block_id, "size_bytes": int(length), "replicas": addresses})
    if len(blocks) != math.ceil(size / block_size) or sum(block["size_bytes"] for block in blocks) != size:
        raise RuntimeError("fsck block count or block sizes do not match the file metadata")

    digest = read_hdfs_hash()
    if digest != manifest["sha256"]:
        raise RuntimeError("Full HDFS read SHA-256 does not match the generated input")
    print(f"VERIFIED: {size} bytes; {len(blocks)} blocks; 3 replicas per block; SHA-256 {digest}", flush=True)


if __name__ == "__main__":
    main()

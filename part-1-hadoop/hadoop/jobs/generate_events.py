"""Generate a reproducible, line-oriented CSV and an independent results oracle."""

import argparse
from collections import Counter
from datetime import datetime, timedelta
import hashlib
import json
from pathlib import Path
import random

TYPES = ("view", "click", "add_to_cart", "purchase", "refund")
TYPE_POOL = ("view",) * 55 + ("click",) * 25 + ("add_to_cart",) * 10 + ("purchase",) * 8 + ("refund",) * 2
DEFAULT_TARGET = 256 * 1024 * 1024
GENERATOR_VERSION = 1


def format_amount(cents):
    sign = "-" if cents < 0 else ""
    return f"{sign}{abs(cents) // 100}.{abs(cents) % 100:02d}"


def sha256_file(path):
    digest = hashlib.sha256()
    with path.open("rb") as stream:
        for chunk in iter(lambda: stream.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def generate(output_dir, target_bytes=DEFAULT_TARGET, seed=42, bad_every=1000):
    if target_bytes <= 0 or bad_every < 0:
        raise ValueError("target_bytes must be positive; bad_every must be nonnegative")
    output_dir = Path(output_dir)
    output_dir.mkdir(parents=True, exist_ok=True)
    data_path = output_dir / "events.csv"
    manifest_path = output_dir / "manifest.json"
    parameters = {"target_bytes": target_bytes, "seed": seed, "bad_every": bad_every}

    if manifest_path.exists():
        manifest = json.loads(manifest_path.read_text())
        if manifest.get("generator_version") != GENERATOR_VERSION or manifest.get("parameters") != parameters:
            raise ValueError("Cached dataset uses different generator parameters; it was not overwritten")
        if not data_path.exists() or data_path.stat().st_size != manifest["size_bytes"] or sha256_file(data_path) != manifest["sha256"]:
            raise ValueError("Cached dataset failed size/SHA-256 verification; it was not overwritten")
        print(f"Reusing verified dataset: {manifest['size_bytes']} bytes; SHA-256 {manifest['sha256']}")
        return manifest

    rng = random.Random(seed)
    start = datetime(2026, 11, 27)
    timestamps = [(start + timedelta(minutes=i)).isoformat() + "Z" for i in range(1440)]
    counts = dict.fromkeys(TYPES, 0)
    sums = dict.fromkeys(TYPES, 0)
    bad_reasons = Counter()
    digest = hashlib.sha256()
    size = total_rows = 0
    buffer = bytearray()
    temporary_data = output_dir / "events.csv.tmp"

    with temporary_data.open("wb") as stream:
        while size < target_bytes:
            total_rows += 1
            event_type = rng.choice(TYPE_POOL)
            user_id = rng.randint(1, 100000)
            timestamp = rng.choice(timestamps)
            cents = rng.randint(1, 100000) if event_type in ("purchase", "refund") else 0
            if event_type == "refund":
                cents = -cents
            fields = [str(total_rows), str(user_id), event_type, timestamp, format_amount(cents)]

            if bad_every and total_rows % bad_every == 0:
                kind = (total_rows // bad_every - 1) % 4
                if kind == 0:
                    fields.pop()
                    bad_reasons["field_count"] += 1
                elif kind == 1:
                    fields[3] = "not-a-timestamp"
                    bad_reasons["timestamp"] += 1
                elif kind == 2:
                    fields[4] = "NaN"
                    bad_reasons["amount"] += 1
                else:
                    fields[2] = ""
                    bad_reasons["missing_type"] += 1
            else:
                # This oracle uses the generated event, before CSV serialization.
                counts[event_type] += 1
                sums[event_type] += cents

            row = (",".join(fields) + "\n").encode("ascii")
            size += len(row)
            buffer.extend(row)
            if len(buffer) >= 1024 * 1024:
                stream.write(buffer)
                digest.update(buffer)
                buffer.clear()
        stream.write(buffer)
        digest.update(buffer)

    manifest = {
        "generator_version": GENERATOR_VERSION,
        "parameters": parameters,
        "columns": ["event_id", "user_id", "type", "produced_at", "amount"],
        "header": False,
        "size_bytes": size,
        "sha256": digest.hexdigest(),
        "total_rows": total_rows,
        "valid_rows": sum(counts.values()),
        "bad_rows": sum(bad_reasons.values()),
        "bad_rows_by_reason": dict(bad_reasons),
        "expected_by_type": {
            event_type: {"count": counts[event_type], "amount_cents": sums[event_type], "amount": format_amount(sums[event_type])}
            for event_type in TYPES
        },
    }
    temporary_manifest = output_dir / "manifest.json.tmp"
    temporary_manifest.write_text(json.dumps(manifest, indent=2, sort_keys=True) + "\n")
    temporary_data.replace(data_path)
    temporary_manifest.replace(manifest_path)
    print(f"Generated {size} bytes; {total_rows} rows ({manifest['bad_rows']} malformed)")
    print(f"SHA-256: {manifest['sha256']}")
    return manifest


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output-dir", type=Path, required=True)
    parser.add_argument("--target-bytes", type=int, default=DEFAULT_TARGET)
    parser.add_argument("--seed", type=int, default=42)
    parser.add_argument("--bad-every", type=int, default=1000)
    args = parser.parse_args()
    generate(args.output_dir, args.target_bytes, args.seed, args.bad_every)


if __name__ == "__main__":
    main()

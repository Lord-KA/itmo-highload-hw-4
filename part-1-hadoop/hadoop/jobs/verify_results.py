"""Check Streaming results and final Hadoop counters against the generator oracle."""

import re

COUNTER_NAMES = (
    "Map input records", "Map output records", "Combine input records",
    "Combine output records", "Reduce input records", "Reduce shuffle bytes", "BadRows",
)
FINAL_AMOUNT = re.compile(r"-?[0-9]+\.[0-9]{2}")


def parse_counters(log):
    counters = {}
    for name, value in re.findall(r"^\s*([^\n=]+?)=(\d+)\s*$", log, re.MULTILINE):
        if name in COUNTER_NAMES:
            counters[name] = int(value)
    for name in ("Map input records", "Map output records", "Reduce input records"):
        if name not in counters:
            raise ValueError(f"Final job counters are missing {name!r}")
    for name in COUNTER_NAMES:
        counters.setdefault(name, 0)
    return counters


def parse_results(text):
    results = {}
    for line in text.splitlines():
        event_type, count_text, amount = line.split("\t")
        if event_type in results or not FINAL_AMOUNT.fullmatch(amount):
            raise ValueError("Duplicate event type or invalid final amount")
        count = int(count_text)
        if count <= 0:
            raise ValueError("Final event counts must be positive")
        whole, fraction = amount.lstrip("-").split(".")
        cents = int(whole) * 100 + int(fraction)
        results[event_type] = {
            "count": count,
            "amount_cents": -cents if amount.startswith("-") else cents,
        }
    return results


def verify_results(result_text, log, manifest, combiner):
    counters = parse_counters(log)
    results = parse_results(result_text)
    expected = {
        event_type: {"count": values["count"], "amount_cents": values["amount_cents"]}
        for event_type, values in manifest["expected_by_type"].items()
        if values["count"] > 0
    }
    if results != expected:
        raise ValueError(f"Results do not match the manifest: {results!r} != {expected!r}")
    expected_counters = {
        "Map input records": manifest["total_rows"],
        "Map output records": manifest["valid_rows"],
        "BadRows": manifest["bad_rows"],
    }
    if not combiner:
        expected_counters["Reduce input records"] = manifest["valid_rows"]
    for name, expected_value in expected_counters.items():
        if counters[name] != expected_value:
            raise ValueError(f"{name}: expected {expected_value}, got {counters[name]}")
    if counters["Reduce input records"] > counters["Map output records"]:
        raise ValueError("Aggregation unexpectedly increased the intermediate record count")
    job_ids = re.findall(r"\bjob_[0-9]+_[0-9]+\b", log)
    if not job_ids:
        raise ValueError("Job log does not contain a Hadoop job ID")
    return {"verified": True, "job_id": job_ids[-1], "counters": counters, "results": results}

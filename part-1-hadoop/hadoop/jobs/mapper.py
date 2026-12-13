"""Validate one physical CSV line per event and emit type, count, integer cents."""

import csv
from datetime import datetime
import re
import sys

EVENT_TYPES = frozenset(("view", "click", "add_to_cart", "purchase", "refund"))
POSITIVE_ID = re.compile(r"[1-9][0-9]*")
TIMESTAMP = re.compile(r"[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}Z")
AMOUNT = re.compile(r"-?[0-9]+\.[0-9]{2}")


def parse_event(line):
    fields = next(csv.reader([line], strict=True))
    if len(fields) != 5:
        raise ValueError("Expected five fields")
    event_id, user_id, event_type, timestamp, amount = fields
    if not POSITIVE_ID.fullmatch(event_id) or not POSITIVE_ID.fullmatch(user_id):
        raise ValueError("IDs must be positive integers")
    if event_type not in EVENT_TYPES:
        raise ValueError("Unknown event type")
    if not TIMESTAMP.fullmatch(timestamp):
        raise ValueError("Expected a UTC timestamp: YYYY-MM-DDTHH:MM:SSZ")
    datetime.fromisoformat(timestamp[:-1])  # Also check the calendar and clock values.
    if not AMOUNT.fullmatch(amount):
        raise ValueError("Expected a finite amount with exactly two decimal places")
    whole, fraction = amount.lstrip("-").split(".")
    cents = int(whole) * 100 + int(fraction)
    return event_type, -cents if amount.startswith("-") else cents


def map_events(source, destination, errors):
    for line in source:
        try:
            event_type, cents = parse_event(line)
        except (csv.Error, ValueError):
            errors.write("reporter:counter:Events,BadRows,1\n")
            continue
        destination.write(f"{event_type}\t1\t{cents}\n")


if __name__ == "__main__":
    map_events(sys.stdin, sys.stdout, sys.stderr)

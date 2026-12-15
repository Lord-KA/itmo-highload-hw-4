"""Sum sorted intermediate records; use unchanged integer output for combining."""

import argparse
import sys


def format_amount(cents):
    sign = "-" if cents < 0 else ""
    return f"{sign}{abs(cents) // 100}.{abs(cents) % 100:02d}"


def aggregate(source, destination, final=False):
    current_type = None
    total_count = total_cents = 0

    def emit():
        amount = format_amount(total_cents) if final else str(total_cents)
        destination.write(f"{current_type}\t{total_count}\t{amount}\n")

    for line in source:
        # Invalid intermediate records indicate a programming error, so fail the task.
        event_type, count_text, cents_text = line.rstrip("\n").split("\t")
        count, cents = int(count_text), int(cents_text)
        if not event_type or count <= 0:
            raise ValueError("Expected an event type and a positive partial count")
        if event_type != current_type:
            if current_type is not None:
                if event_type < current_type:
                    raise ValueError("Intermediate records must be sorted by event type")
                emit()
            current_type = event_type
            total_count = total_cents = 0
        total_count += count
        total_cents += cents
    if current_type is not None:
        emit()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--final", action="store_true", help="Print decimal amounts for final results")
    args = parser.parse_args()
    aggregate(sys.stdin, sys.stdout, final=args.final)

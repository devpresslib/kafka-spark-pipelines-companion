"""Inspect the fixed Northstar Shop producer fixture without Docker."""

import csv
from datetime import datetime
import json
from pathlib import Path
import sys

ROOT = Path(__file__).resolve().parents[2]
FIELDS = {"event_id", "order_id", "event_type", "occurred_at", "published_at", "amount_cents"}


def validate(event):
    if set(event) != FIELDS:
        raise ValueError(f"Unexpected event shape: {event.keys()}")
    if any(not isinstance(event[field], str) or not event[field].strip()
           for field in FIELDS - {"amount_cents"}):
        raise ValueError("Event strings must be populated")
    if event["event_type"] not in {"order_placed", "payment_captured"}:
        raise ValueError("Unknown event type")
    if type(event["amount_cents"]) is not int or event["amount_cents"] <= 0:
        raise ValueError("Expected an amount in positive integer cents")
    timestamps = []
    for field in ("occurred_at", "published_at"):
        value = event[field]
        if not value.endswith("Z"):
            raise ValueError(f"Expected UTC for {field}")
        timestamps.append(datetime.fromisoformat(value))
    if timestamps[0] > timestamps[1]:
        raise ValueError("Publication precedes occurrence")


def inspect():
    known = {}
    for filename in ("opening.ndjson", "late.ndjson"):
        for raw in (ROOT / "events" / filename).read_text(encoding="utf-8").splitlines():
            event = json.loads(raw)
            validate(event)
            event_id = event["event_id"]
            duplicate = event_id in known
            if duplicate and known[event_id] != event:
                raise ValueError(f"Conflicting payloads for {event_id}")
            known[event_id] = event
            yield (filename, event_id, event["order_id"], event["event_type"],
                   "repeat" if duplicate else "first")


def main():
    writer = csv.writer(sys.stdout, lineterminator="\n")
    writer.writerow(("fixture", "event_id", "kafka_key", "event_type", "delivery"))
    writer.writerows(inspect())


if __name__ == "__main__":
    main()

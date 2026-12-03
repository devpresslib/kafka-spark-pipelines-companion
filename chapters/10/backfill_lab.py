"""Decode retained synthetic deliveries and compare two hourly candidate revisions."""

import argparse
from collections import defaultdict
import csv
from dataclasses import dataclass
from datetime import UTC, datetime
import io
import json
from pathlib import Path


HERE = Path(__file__).resolve().parent
EVENTS = HERE.parents[1] / "events"


@dataclass(frozen=True)
class Event:
    event_id: str
    order_id: str
    event_type: str
    occurred_at: datetime
    published_at: datetime
    amount_cents: int


def timestamp(value):
    parsed = datetime.fromisoformat(value)
    if parsed.utcoffset() is None:
        raise ValueError("timezone required")
    return parsed.astimezone(UTC)


def decode(raw, supported_versions):
    try:
        payload = json.loads(raw)
    except json.JSONDecodeError:
        return None, "invalid_json"
    if not isinstance(payload, dict):
        return None, "invalid_envelope"
    version = payload.get("schema_version", 1)
    if type(version) is not int or version not in supported_versions:
        return None, "unsupported_version"

    try:
        event_id, order_id, event_type = (payload[key] for key in ("event_id", "order_id", "event_type"))
        if any(not isinstance(value, str) or not value.strip() for value in (event_id, order_id)):
            return None, "invalid_identifier"
        if event_type not in ("order_placed", "payment_captured"):
            return None, "invalid_event_type"
        occurred = timestamp(payload["occurred_at"])
        published = timestamp(payload["published_at"])
        if version == 1:
            amount = payload["amount_cents"]
        else:
            money = payload["money"]
            if money["currency"] != "USD":
                return None, "unsupported_currency"
            amount = money["minor"]
        if type(amount) is not int or amount <= 0 or published < occurred:
            return None, "invalid_value"
    except (KeyError, TypeError, ValueError, OverflowError):
        return None, "invalid_value"
    return Event(event_id, order_id, event_type, occurred, published, amount), "accepted"


def evaluate(records, supported_versions):
    ledger = {}
    dispositions = []
    for offset, raw in records:
        event, disposition = decode(raw, supported_versions)
        if event is not None:
            incumbent = ledger.get(event.event_id)
            if incumbent is None:
                ledger[event.event_id] = event
            elif incumbent == event:
                disposition = "duplicate"
            else:
                disposition = "identity_conflict"
        dispositions.append((offset, disposition))
    return ledger, dispositions


def summarize(events):
    hours = defaultdict(list)
    for event in events:
        hour = event.occurred_at.replace(minute=0, second=0, microsecond=0)
        hours[hour].append(event)
    rows = []
    for hour, events_at_hour in sorted(hours.items()):
        placed = {event.order_id for event in events_at_hour if event.event_type == "order_placed"}
        captures = [event for event in events_at_hour if event.event_type == "payment_captured"]
        rows.append((hour.strftime("%H:%M"), len(placed), len({event.order_id for event in captures}),
                     sum(event.amount_cents for event in captures)))
    return rows


def csv_result(header, rows):
    text = io.StringIO()
    writer = csv.writer(text, lineterminator="\n")
    writer.writerow(header)
    writer.writerows(rows)
    return text.getvalue()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--capture", action="store_true", help="Write verified results alongside the lab")
    options = parser.parse_args()
    inputs = (EVENTS / "opening.ndjson", EVENTS / "late.ndjson", HERE / "additional.ndjson")
    records = list(enumerate(line for file in inputs for line in file.read_text(encoding="utf-8").splitlines()))

    before, before_audit = evaluate(records, {1})
    candidate, candidate_audit = evaluate(records, {1, 2})
    before_hours = summarize(before.values())
    candidate_hours = summarize(candidate.values())
    if before_hours != [("09:00", 3, 2, 7300), ("10:00", 1, 0, 0)]:
        raise ValueError(f"Unexpected v1-only result: {before_hours}")
    if candidate_hours != [("09:00", 3, 3, 8100), ("10:00", 1, 0, 0)] or set(candidate) - set(before) != {"e-107"}:
        raise ValueError(f"Unexpected v1+v2 candidate: {candidate_hours}")
    if [disposition for offset, disposition in candidate_audit[7:]] != [
            "accepted", "duplicate", "identity_conflict", "unsupported_version", "invalid_json"]:
        raise ValueError(f"Unexpected v1+v2 dispositions: {candidate_audit}")
    if evaluate(records, {1, 2}) != (candidate, candidate_audit):
        raise ValueError("Rebuilding from the same input changed the candidate")

    results = {
        "hourly_comparison.csv": csv_result(("decoder", "hour_utc", "placed", "paid", "captured_cents"),
            [("v1 only", *row) for row in before_hours] + [("v1 and v2", *row) for row in candidate_hours]),
        "receipt_comparison.csv": csv_result(("fixture_offset", "v1 only", "v1 and v2"),
            [(offset, old, new) for (offset, old), (_, new) in zip(before_audit[7:], candidate_audit[7:], strict=True)]),
    }
    for name, result in results.items():
        path = HERE / name
        if options.capture:
            path.write_text(result, encoding="utf-8", newline="\n")
        elif path.read_text(encoding="utf-8") != result:
            raise ValueError(f"Saved output differs: {name}")
        print(result, end="")


if __name__ == "__main__":
    main()

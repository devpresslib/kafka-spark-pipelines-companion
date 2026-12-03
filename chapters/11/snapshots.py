"""Capture source coverage and live pipeline metrics for the incident lab."""

import argparse
import csv
import io
import json
from datetime import datetime, timedelta
from pathlib import Path
import sys
from uuid import uuid4

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE.parents[1]))
import lab


def snapshot(project, manifest):
    start = datetime.fromisoformat(manifest["hour_utc"])
    end = start + timedelta(hours=1)
    as_of = datetime.fromisoformat(manifest["as_of"])
    if as_of < end:
        raise ValueError("The snapshot clock precedes the end of the requested hour")
    # Reformat the parsed timestamp before passing it into the psql variable.
    query = f"\\set hour_utc {start.isoformat()}\n" + (HERE / "window_events.sql").read_text()
    rows = list(csv.DictReader(io.StringIO(lab.psql(project, query))))
    if any(datetime.fromisoformat(row["published_at"]) > as_of for row in rows):
        raise ValueError("The staged ledger has a delivery newer than the snapshot clock")
    expected = set(manifest["expected_event_ids"])
    observed = {row["event_id"] for row in rows}
    missing = sorted(expected - observed)
    unexpected = sorted(observed - expected)
    captures = [row for row in rows if row["event_type"] == "payment_captured"]
    complete = manifest["source_sealed"] and not (missing or unexpected)
    return {
        "schema_version": 1,
        "snapshot_id": manifest["id"],
        "as_of": manifest["as_of"],
        "hour_start_utc": manifest["hour_utc"],
        "hour_end_utc": end.isoformat().replace("+00:00", "Z"),
        "status": "complete" if complete else "partial",
        "metrics": {
            "orders_placed": len({row["order_id"] for row in rows if row["event_type"] == "order_placed"}),
            "paid_orders": len({row["order_id"] for row in captures}),
            "captured_cents": sum(int(row["amount_cents"]) for row in captures),
        },
        "coverage": {
            "basis": "synthetic_source_manifest",
            "source_sealed": manifest["source_sealed"],
            "expected_events": len(expected),
            "observed_events": len(observed),
            "missing_event_ids": missing,
            "unexpected_event_ids": unexpected,
        },
        "latest_observed_publish_at": max((row["published_at"] for row in rows), default=None),
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--capture", action="store_true")
    args = parser.parse_args()
    manifests = json.loads((HERE / "source_manifest.json").read_text(encoding="utf-8"))
    snapshots = []
    project = f"ksp-snapshots-{uuid4().hex[:10]}"

    def observe(live_project, stage):
        snapshots.extend(snapshot(live_project, item) for item in manifests if item["stage"] == stage)

    try:
        lab.compose(project, "build", "spark")
        lab.verify(project, observe=observe)
        observed = [
            (item["snapshot_id"], item["status"], item["metrics"]["captured_cents"],
             item["coverage"]["missing_event_ids"])
            for item in snapshots
        ]
        if observed != [
            ("late_payment_open", "partial", 4200, ["e-105"]),
            ("late_payment_recovered", "complete", 7300, []),
            ("next_hour_closed", "complete", 0, []),
        ]:
            raise ValueError(f"Unexpected snapshot status or totals: {observed}")
        output = json.dumps(snapshots, indent=2) + "\n"
        path = HERE / "expected_snapshots.json"
        if args.capture:
            path.write_text(output, encoding="utf-8", newline="\n")
        elif path.read_text(encoding="utf-8") != output:
            raise ValueError("The snapshots differ from the captured evidence")
        print("PASS: staged metrics, coverage, and snapshot contract")
    finally:
        lab.compose(project, "down", "--volumes")


if __name__ == "__main__":
    main()

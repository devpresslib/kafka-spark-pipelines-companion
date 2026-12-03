"""Check two incident triage decisions against captured pipeline snapshots."""

import argparse
import csv
from datetime import datetime, timedelta
import io
import json
from pathlib import Path


HERE = Path(__file__).resolve().parent
SOURCE = HERE.parent / "11" / "expected_snapshots.json"


def window(item):
    start = datetime.fromisoformat(item["hour_start_utc"])
    end = datetime.fromisoformat(item["hour_end_utc"])
    if (
        start.utcoffset() != timedelta(0)
        or end.utcoffset() != timedelta(0)
        or any((start.minute, start.second, start.microsecond))
        or end - start != timedelta(hours=1)
    ):
        raise ValueError("Expected a one-hour window aligned to a UTC hour")
    return start, end


def evaluate(before, after):
    if any(item["schema_version"] != 1 for item in (before, after)):
        raise ValueError("Unsupported snapshot version")
    if datetime.fromisoformat(after["as_of"]) <= datetime.fromisoformat(before["as_of"]):
        raise ValueError("Snapshots are out of observation order")
    delta = after["metrics"]["captured_cents"] - before["metrics"]["captured_cents"]
    statuses = (before["status"], after["status"])
    if any(status not in {"partial", "complete"} for status in statuses):
        raise ValueError("Unrecognized coverage status")
    before_start, before_end = window(before)
    after_start, _ = window(after)
    if before_start == after_start:
        return "same_hour_revision", delta, "recheck_source_coverage"
    if before_end != after_start:
        raise ValueError("Cross-hour comparisons require consecutive windows")
    if "partial" in statuses:
        return "defer_comparison", delta, "recheck_source_coverage"
    if delta < 0:
        return "observed_decline", delta, "investigate_cause"
    return "no_observed_decline", delta, "none"


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--capture", action="store_true")
    args = parser.parse_args()
    snapshots = json.loads(SOURCE.read_text(encoding="utf-8"))
    opening, recovered, closed = snapshots
    decisions = [evaluate(opening, recovered), evaluate(recovered, closed), evaluate(opening, closed)]
    if decisions != [
        ("same_hour_revision", 3100, "recheck_source_coverage"),
        ("observed_decline", -7300, "investigate_cause"),
        ("defer_comparison", -4200, "recheck_source_coverage"),
    ]:
        raise ValueError(f"Unexpected incident decisions: {decisions}")
    buffer = io.StringIO()
    writer = csv.writer(buffer, lineterminator="\n")
    writer.writerow(["comparison", "decision", "delta_cents", "next_step"])
    for case, decision in zip(("recheck", "adjacent_closed", "incomplete_baseline"), decisions, strict=True):
        writer.writerow((case, *decision))
    output = buffer.getvalue()
    path = HERE / "incident_decisions.csv"
    if args.capture:
        path.write_text(output, encoding="utf-8", newline="\n")
    elif path.read_text(encoding="utf-8") != output:
        raise ValueError("The incident decisions differ from the captured evidence")
    print(output, end="")


if __name__ == "__main__":
    main()

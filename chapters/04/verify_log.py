"""Compare Kafka coordinates, retained offsets, and isolated replays."""

import argparse
from collections import defaultdict
import csv
import io
import json
from pathlib import Path
import re
import sys
from uuid import uuid4

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT))

from lab import KAFKA_BIN, TOPIC, compose, send


def kafka(project, tool, *options):
    return compose(
        project, "exec", "-T", "kafka", f"{KAFKA_BIN}/kafka-{tool}.sh",
        "--bootstrap-server", "kafka:9092", *options, capture=True,
    )


def read_records(project, count, *start):
    output = kafka(
        project, "console-consumer", "--topic", TOPIC, "--max-messages", str(count),
        "--timeout-ms", "30000", "--property", "print.partition=true",
        "--property", "print.offset=true", "--property", "print.key=true", *start,
    )
    records = []
    for line in output.splitlines():
        partition, offset, key, value = line.split("\t", 3)
        event = json.loads(value)
        records.append((int(partition.removeprefix("Partition:")),
                        int(offset.removeprefix("Offset:")), key, event))
    if len(records) != count:
        raise ValueError(f"Expected {count} records, read {len(records)}")
    return sorted(records)


def offsets(project, boundary):
    output = kafka(project, "get-offsets", "--topic", TOPIC, "--time", boundary)
    return {int(partition): int(offset) for _, partition, offset in
            (line.split(":") for line in output.splitlines())}


def csv_text(fields, rows):
    output = io.StringIO()
    writer = csv.writer(output, lineterminator="\n")
    writer.writerow(fields)
    writer.writerows(rows)
    return output.getvalue()


def verify(project):
    compose(project, "up", "-d", "--wait", "kafka")
    kafka(project, "topics", "--create", "--topic", TOPIC,
          "--partitions", "3", "--replication-factor", "1")
    description = kafka(project, "topics", "--describe", "--topic", TOPIC)
    if not re.search(r"PartitionCount:\s*3\s+ReplicationFactor:\s*1", description):
        raise ValueError(description)

    send(project, "opening.ndjson")
    send(project, "late.ndjson")
    report = read_records(project, 6, "--group", "lab-report", "--from-beginning")
    audit = read_records(project, 6, "--group", "lab-audit", "--from-beginning")
    if report != audit:
        raise ValueError("Independent groups received different Kafka records")

    earliest, latest = offsets(project, "earliest"), offsets(project, "latest")
    if sorted(earliest) != [0, 1, 2] or earliest != {p: 0 for p in latest}:
        raise ValueError(f"Unexpected earliest offsets: {earliest}")
    if sum(latest.values()) != 6:
        raise ValueError(f"Unexpected end offsets: {latest}")

    observed_by_key = defaultdict(list)
    partitions_by_key = defaultdict(set)
    log_rows = []
    for partition, offset, key, event in report:
        if event["order_id"] != key:
            raise ValueError(f"Kafka key {key} differs from payload order")
        partitions_by_key[key].add(partition)
        observed_by_key[key].append(event["event_id"])
        log_rows.append((partition, offset, key, event["event_id"], event["event_type"]))
    if observed_by_key != {
        "o-1": ["e-101", "e-103", "e-103"],
        "o-2": ["e-102", "e-105"],
        "o-3": ["e-104"],
    } or any(len(partitions) != 1 for partitions in partitions_by_key.values()):
        raise ValueError(f"Unexpected key sequence or mapping: {observed_by_key}")

    target_partition, target_offset, _, _ = next(
        record for record in report if record[3]["event_id"] == "e-105"
    )
    suffix = [record for record in report
              if record[0] == target_partition and record[1] >= target_offset]
    selected = read_records(project, len(suffix), "--partition", str(target_partition),
                            "--offset", str(target_offset))
    if selected != suffix:
        raise ValueError("Explicit replay did not read the requested suffix")

    return {
        (3, "log_records.csv"): csv_text(
            ("partition", "offset", "key", "event_id", "event_type"), log_rows),
        (4, "offset_boundaries.csv"): csv_text(
            ("partition", "earliest_offset", "end_offset"),
            [(partition, earliest[partition], latest[partition]) for partition in sorted(latest)]),
        (4, "replay_checks.csv"): csv_text(
            ("read", "records", "unique_event_ids", "start_partition", "start_offset"),
            [("lab-report", len(report), len({r[3]["event_id"] for r in report}), "", ""),
             ("lab-audit", len(audit), len({r[3]["event_id"] for r in audit}), "", ""),
             ("late-payment-suffix", len(selected),
              len({r[3]["event_id"] for r in selected}), target_partition, target_offset)]),
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--capture", action="store_true", help="Refresh the checked CSVs")
    parser.add_argument("--keep", action="store_true", help="Keep the generated Compose project")
    options = parser.parse_args()
    project = f"kafka-book-intro-{uuid4().hex[:10]}"
    print(f"Compose project {project}", flush=True)
    try:
        for (chapter, name), data in verify(project).items():
            path = ROOT / "chapters" / f"{chapter:02d}" / name
            if options.capture:
                path.write_text(data, encoding="utf-8", newline="\n")
            elif path.read_text(encoding="utf-8") != data:
                raise ValueError(f"Observed results changed: {path}")
        print("PASS: key ordering, offset bounds, independent groups, and partition replay.")
    finally:
        if not options.keep:
            compose(project, "down", "--volumes")


if __name__ == "__main__":
    main()

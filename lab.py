"""Run the end-to-end pilot in a fresh Docker Compose project."""

import argparse
import csv
import io
import json
from pathlib import Path
import re
import subprocess
from uuid import uuid4


ROOT = Path(__file__).resolve().parent
KAFKA_BIN = "/opt/kafka/bin"
TOPIC = "commerce.events"


def compose(project, *args, data=None, capture=False):
    return subprocess.run(["docker", "compose", "-p", project, *args], cwd=ROOT,
                          input=data, text=True, encoding="utf-8", errors="replace",
                          stdout=subprocess.PIPE if capture else None, check=True).stdout


def send(project, fixture):
    events = (ROOT / "events" / fixture).read_text(encoding="utf-8").splitlines()
    records = "\n".join(f'{json.loads(event)["order_id"]}\t{event}' for event in events) + "\n"
    compose(project, "exec", "-T", "kafka", f"{KAFKA_BIN}/kafka-console-producer.sh",
            "--bootstrap-server", "kafka:9092", "--topic", TOPIC,
            "--property", "parse.key=true", data=records)


def process(project, expected_records):
    run_log = compose(project, "run", "--rm", "--no-deps", "spark", "/opt/spark/bin/spark-submit",
            "--master", "local[2]", "--conf", "spark.jars.ivy=/work/ivy",
            "--conf", "spark.sql.shuffle.partitions=2", "--conf", "spark.ui.enabled=false",
            "--repositories", "https://repo.maven.apache.org/maven2",
            "--packages", "org.apache.spark:spark-sql-kafka-0-10_2.13:4.0.1", "/work/stream.py", capture=True)
    observed = re.findall(r"^Committed batch \d+: received (\d+) Kafka records$", run_log, re.M)
    if sum(map(int, observed)) != expected_records:
        raise ValueError(f"Expected {expected_records} new Kafka records. Spark output:\n{run_log}")
    print(run_log, end="", flush=True)


def psql(project, sql):
    return compose(project, "exec", "-T", "postgres", "psql", "-Xq", "--csv", "-U", "lab",
                   "-d", "lab", "-v", "ON_ERROR_STOP=1", "-f", "-", data=sql, capture=True)


def hourly(project):
    return psql(project, (ROOT / "sql" / "hourly.sql").read_text(encoding="utf-8"))


def metrics(raw):
    return [(r["hour_utc"], int(r["orders_placed"]), int(r["paid_orders"]), int(r["captured_cents"]))
            for r in csv.DictReader(io.StringIO(raw))]


def verify(project, observe=None):
    compose(project, "up", "-d", "--wait", "kafka", "postgres")
    compose(project, "exec", "-T", "kafka", f"{KAFKA_BIN}/kafka-topics.sh",
            "--bootstrap-server", "kafka:9092", "--create", "--topic", TOPIC,
            "--partitions", "3", "--replication-factor", "1")

    send(project, "opening.ndjson")
    process(project, 4)
    opening = hourly(project)
    if metrics(opening) != [("2024-03-01 09:00:00", 2, 1, 4200), ("2024-03-01 10:00:00", 1, 0, 0)]:
        raise ValueError(f"Unexpected opening metrics:\n{opening}")
    if observe:
        observe(project, "opening")

    send(project, "late.ndjson")
    process(project, 2)
    late = hourly(project)
    if metrics(late) != [("2024-03-01 09:00:00", 2, 2, 7300), ("2024-03-01 10:00:00", 1, 0, 0)]:
        raise ValueError(f"Unexpected late-event metrics:\n{late}")
    if observe:
        observe(project, "after_late")

    send(project, "opening.ndjson")
    send(project, "late.ndjson")
    process(project, 6)
    ledger = psql(project, "SELECT COUNT(*) AS unique_events FROM commerce_event;")
    if hourly(project) != late or ledger != "unique_events\n5\n":
        raise ValueError("Repeated delivery changed the metric or the number of unique events")
    return {"opening.csv": opening, "after_late.csv": late, "replay_ledger.csv": ledger}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--capture", action="store_true", help="Record CSV only after all integration checks pass")
    parser.add_argument("--keep", action="store_true", help="Leave this lab's containers and volumes for inspection")
    args = parser.parse_args()
    project = f"kafka-spark-book-{uuid4().hex[:10]}"
    try:
        compose(project, "build", "spark")
        results = verify(project)
        for name, raw in results.items():
            path = ROOT / "results" / name
            if args.capture:
                path.parent.mkdir(exist_ok=True)
                path.write_text(raw, encoding="utf-8", newline="\n")
            elif raw != path.read_text(encoding="utf-8"):
                raise ValueError(f"Output changed: {name}")
        print("PASS: opening metrics, late payment, duplicate delivery, checkpoint reuse, and replay.")
    finally:
        if args.keep:
            print(f"Retained Compose project {project}. Inspect with docker compose -p {project} ps.", flush=True)
        else:
            compose(project, "down", "--volumes")


if __name__ == "__main__":
    main()

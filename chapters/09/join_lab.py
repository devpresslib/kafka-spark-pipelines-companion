"""Run a bounded left outer join across two local Spark file streams."""

import argparse
import csv
import io
import json
from pathlib import Path
import tempfile

from pyspark.sql import SparkSession, functions as F


HERE = Path(__file__).resolve().parent
EVENTS = HERE.parents[1] / "events"
SCHEMA = "event_id STRING, order_id STRING, occurred_at STRING"


def read_fixture(name):
    return [json.loads(line) for line in (EVENTS / name).read_text(encoding="utf-8").splitlines()]


def publish(root, side, stage, events):
    staged = root / "new.ndjson"
    staged.write_text("".join(json.dumps(event) + "\n" for event in events), encoding="utf-8")
    staged.replace(root / side / f"{stage}.ndjson")


def observe(spark, root):
    def source(side, event_time):
        return (spark.readStream.schema(SCHEMA).json(str(root / side))
                .select("event_id", "order_id", F.to_timestamp("occurred_at").alias(event_time))
                .withWatermark(event_time, "2 hours"))

    orders = source("orders", "placed_at").alias("o")
    payments = source("payments", "captured_at").alias("p")
    condition = F.expr((HERE / "join_condition.sql").read_text(encoding="utf-8"))
    joined = orders.join(payments, condition, "left_outer").select(
        F.col("o.order_id").alias("order_id"), F.col("p.event_id").alias("capture_id"))

    observed = []

    def collect_batch(frame, batch_id):
        observed.extend((row.order_id, row.capture_id or "unmatched") for row in frame.collect())

    query = (joined.writeStream.outputMode("append").foreachBatch(collect_batch)
             .option("checkpointLocation", str(root / "checkpoint")).start())
    report = []

    def record(label, expected):
        query.processAllAvailable()
        current = sorted(observed)
        if current != expected:
            raise ValueError(f"{label}: expected {expected!r}, observed {current!r}")
        report.extend((label, order, capture) for order, capture in current)

    def event(event_id, order_id, occurred_at):
        return {"event_id": event_id, "order_id": order_id, "occurred_at": occurred_at}

    first = [("o-1", "e-103")]
    second = first + [("o-2", "e-105")]
    third = second + [("o-3", "unmatched"), ("o-advance", "e-advance-pay")]
    try:
        opening = read_fixture("opening.ndjson")
        publish(root, "orders", 1, [row for row in opening if row["event_type"] == "order_placed"])
        publish(root, "payments", 1, [row for row in opening if row["event_type"] == "payment_captured"])
        record("opening", first)

        late = read_fixture("late.ndjson")
        beyond_range = event("e-outside", "o-3", "2024-03-01T10:35:00Z")
        publish(root, "payments", 2, [row for row in late if row["event_id"] == "e-105"] + [beyond_range])
        record("late but eligible", second)

        publish(root, "orders", 3, [event("e-advance-order", "o-advance", "2024-03-01T13:30:00Z")])
        publish(root, "payments", 3, [event("e-advance-pay", "o-advance", "2024-03-01T13:31:00Z")])
        record("advanced", third)

        publish(root, "payments", 4, [event("e-too-late", "o-3", "2024-03-01T10:10:00Z")])
        record("after eviction", third)
    finally:
        query.stop()
    return report


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--capture", type=Path, help="Write verified CSV to this path")
    options = parser.parse_args()
    spark = (SparkSession.builder.appName("Chapter 9 bounded join")
             .config("spark.sql.session.timeZone", "UTC")
             .config("spark.sql.shuffle.partitions", 2)
             .config("spark.sql.streaming.multipleWatermarkPolicy", "min").getOrCreate())
    spark.sparkContext.setLogLevel("WARN")
    try:
        if spark.version != "4.0.1":
            raise RuntimeError(f"Expected Spark 4.0.1, got {spark.version}")
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            for side in ("orders", "payments"):
                (root / side).mkdir()
            observed = observe(spark, root)
    finally:
        spark.stop()
    evidence = io.StringIO()
    writer = csv.writer(evidence, lineterminator="\n")
    writer.writerow(("stage", "order_id", "capture_id"))
    writer.writerows(observed)
    result = evidence.getvalue()
    if options.capture:
        options.capture.write_text(result, encoding="utf-8", newline="\n")
    elif result != (HERE / "join_results.csv").read_text(encoding="utf-8"):
        raise ValueError("Bounded join result differs from checked evidence")
    print(result, end="")


if __name__ == "__main__":
    main()

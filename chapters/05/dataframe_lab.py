"""Inspect a bounded sample before using the same operations on a stream."""

import argparse
import csv
import sys

from pyspark.sql import SparkSession, functions as F


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--explain", action="store_true")
    args = parser.parse_args()
    spark = SparkSession.builder.appName("book-dataframe").getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")
    try:
        events = spark.read.schema(
            "event_id STRING, order_id STRING, event_type STRING, "
            "occurred_at STRING, published_at STRING, amount_cents LONG"
        ).json(["/work/events/opening.ndjson", "/work/events/late.ndjson"])
        payments = events.where(F.col("event_type") == "payment_captured").select(
            "event_id", "amount_cents"
        )
        unique = payments.dropDuplicates(["event_id", "amount_cents"])
        conflicting = unique.groupBy("event_id").count().where(F.col("count") > 1)
        if conflicting.take(1):
            raise ValueError("A capture ID has conflicting amounts")
        totals = unique.agg(F.count("*").alias("captures"), F.sum("amount_cents").alias("cents"))
        if args.explain:
            totals.explain()
        observed = [payments.count(), *totals.first()]
        if observed != [3, 2, 7300]:
            raise ValueError(f"Unexpected fixture result: {observed}")
        writer = csv.writer(sys.stdout, lineterminator="\n")
        writer.writerow(["capture_deliveries", "unique_capture_events", "captured_cents"])
        writer.writerow(observed)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()

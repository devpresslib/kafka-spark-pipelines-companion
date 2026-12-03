"""Observe a five-minute payment window before and after the watermark."""

import json
from pathlib import Path
from tempfile import TemporaryDirectory

from pyspark.sql import SparkSession, functions as F


def publish(directory, number, events):
    staging = directory.parent / f"{number}.json"
    staging.write_text("".join(json.dumps(event) + "\n" for event in events), encoding="utf-8")
    staging.rename(directory / staging.name)


def payment(event_id, time, cents):
    return {"event_id": event_id, "occurred_at": f"2025-03-04T{time}Z", "amount_cents": cents}


def main():
    spark = (SparkSession.builder.appName("Chapter 6 watermark check")
             .config("spark.sql.session.timeZone", "UTC")
             .config("spark.sql.shuffle.partitions", "2")
             .getOrCreate())
    spark.sparkContext.setLogLevel("WARN")
    try:
        with TemporaryDirectory(prefix="northstar-window-") as scratch:
            directory = Path(scratch) / "input"
            directory.mkdir()
            latest = {}

            def record(batch, batch_id):
                for row in batch.collect():
                    latest[row.start] = row.captured_cents

            source = spark.readStream.schema(
                "event_id STRING, occurred_at TIMESTAMP, amount_cents INT"
            ).json(str(directory))
            windows = (source.withWatermark("occurred_at", "10 minutes")
                       .groupBy(F.window("occurred_at", "5 minutes"))
                       .agg(F.sum("amount_cents").alias("captured_cents"))
                       .select(F.date_format("window.start", "HH:mm").alias("start"),
                               "captured_cents"))
            query = (windows.writeStream.outputMode("update")
                     .option("checkpointLocation", str(Path(scratch) / "checkpoint"))
                     .foreachBatch(record).start())
            try:
                publish(directory, 1, [payment("evt-window-base", "09:01:00", 4200)])
                query.processAllAvailable()
                assert latest == {"09:00": 4200}, latest
                print("RESULT baseline,09:00,4200", flush=True)

                publish(directory, 2, [payment("evt-window-early", "09:04:00", 300)])
                query.processAllAvailable()
                assert latest == {"09:00": 4500}, latest
                print("RESULT accepted,09:00,4500", flush=True)

                publish(directory, 3, [payment("evt-window-clock", "09:26:00", 100)])
                query.processAllAvailable()
                assert latest == {"09:00": 4500, "09:25": 100}, latest
                print("RESULT advanced,09:25,100", flush=True)

                publish(directory, 4, [payment("evt-window-late", "09:04:30", 3100),
                                       payment("evt-window-open", "09:27:00", 20)])
                query.processAllAvailable()
                assert latest == {"09:00": 4500, "09:25": 120}, latest
                assert any(operator["numRowsDroppedByWatermark"] > 0
                           for progress in query.recentProgress
                           for operator in progress.get("stateOperators", [])), query.recentProgress
                print("RESULT after-late,09:00,4500", flush=True)
                print("RESULT after-late,09:25,120", flush=True)
            finally:
                query.stop()
    finally:
        spark.stop()


if __name__ == "__main__":
    main()

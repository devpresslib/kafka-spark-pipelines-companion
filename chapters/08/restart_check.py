"""Fail after a sink commit, then restart Structured Streaming from its checkpoint."""

import json
from contextlib import closing
from pathlib import Path
import sqlite3
from tempfile import TemporaryDirectory

from pyspark.errors import StreamingQueryException
from pyspark.sql import SparkSession


FAILURE = "chapter-8-after-sink-commit"


def main():
    spark = (SparkSession.builder.appName("Chapter 8 restart check")
             .config("spark.sql.session.timeZone", "UTC").getOrCreate())
    spark.sparkContext.setLogLevel("WARN")
    try:
        with TemporaryDirectory(prefix="northstar-restart-") as scratch:
            run(spark, Path(scratch))
    finally:
        spark.stop()


def run(spark, directory):
    source_dir = directory / "input"
    source_dir.mkdir()
    ledger_path = directory / "ledger.sqlite"
    with closing(sqlite3.connect(ledger_path)) as db, db:
        db.execute("CREATE TABLE ledger (event_id TEXT PRIMARY KEY, amount_cents INTEGER NOT NULL)")
        db.execute("CREATE TABLE attempts (batch_id INTEGER NOT NULL)")
    (source_dir / "payments.json").write_text(json.dumps({
        "event_id": "evt-restart-01", "amount_cents": 4200,
    }) + "\n", encoding="utf-8")

    def start(fail_after_commit):
        def write(batch, batch_id):
            rows = batch.collect()
            if not rows:
                return
            with closing(sqlite3.connect(ledger_path)) as db, db:
                db.execute("INSERT INTO attempts VALUES (?)", (batch_id,))
                db.executemany("""
                    INSERT INTO ledger VALUES (?, ?)
                    ON CONFLICT (event_id) DO NOTHING
                    """, [(row.event_id, row.amount_cents) for row in rows])
                for row in rows:
                    stored = db.execute("SELECT amount_cents FROM ledger WHERE event_id = ?",
                                        (row.event_id,)).fetchone()
                    assert stored == (row.amount_cents,), stored
            if fail_after_commit:
                raise RuntimeError(FAILURE)

        source = spark.readStream.schema("event_id STRING, amount_cents INT").json(str(source_dir))
        return (source.writeStream.option("checkpointLocation", str(directory / "checkpoint"))
                .trigger(availableNow=True).foreachBatch(write).start())

    def capture(stage, expected):
        with closing(sqlite3.connect(ledger_path)) as db:
            attempts = [row[0] for row in db.execute("SELECT batch_id FROM attempts ORDER BY rowid")]
            rows, cents = db.execute("SELECT COUNT(*), SUM(amount_cents) FROM ledger").fetchone()
        assert (attempts, rows, cents) == expected, (attempts, rows, cents)
        print(f"RESULT {stage},{'/'.join(map(str, attempts))},{rows},{cents}", flush=True)

    try:
        start(fail_after_commit=True).awaitTermination()
    except StreamingQueryException as error:
        if FAILURE not in str(error):
            raise
    else:
        raise AssertionError("Expected the query to fail after committing")
    capture("after-failure", ([0], 1, 4200))

    start(fail_after_commit=False).awaitTermination()
    capture("after-restart", ([0, 0], 1, 4200))

    start(fail_after_commit=False).awaitTermination()
    capture("after-idle-run", ([0, 0], 1, 4200))


if __name__ == "__main__":
    main()

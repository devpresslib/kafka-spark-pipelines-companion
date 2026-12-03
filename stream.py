"""Load one bounded Kafka micro-batch at a time into the teaching event ledger."""

import os

import psycopg
from pyspark.sql import SparkSession, functions as F, types as T


EVENT = T.StructType([
    T.StructField("event_id", T.StringType()),
    T.StructField("order_id", T.StringType()),
    T.StructField("event_type", T.StringType()),
    T.StructField("occurred_at", T.StringType()),
    T.StructField("published_at", T.StringType()),
    T.StructField("amount_cents", T.IntegerType()),
])
EVENT_LIMIT = 1000


def write_batch(frame, batch_id):
    records = frame.take(EVENT_LIMIT + 1)
    if len(records) > EVENT_LIMIT:
        raise ValueError("The pilot driver sink supports at most 1,000 rows per micro-batch")
    if not records:
        return

    with psycopg.connect(os.environ["LAB_PG_DSN"], options="-c TimeZone=UTC") as db:
        for row in records:
            event = row.event
            if event is None or any(value is None for value in event) or event.order_id != row.key:
                raise ValueError(f"Invalid event or key at Kafka offset {row.offset}")
            payload = tuple(event)
            stored = db.execute("""
                INSERT INTO commerce_event
                    (event_id, order_id, event_type, occurred_at, published_at, amount_cents)
                VALUES (%s, %s, %s, %s::timestamptz, %s::timestamptz, %s)
                ON CONFLICT (event_id) DO UPDATE SET event_id = EXCLUDED.event_id
                WHERE (commerce_event.order_id, commerce_event.event_type,
                       commerce_event.occurred_at, commerce_event.published_at,
                       commerce_event.amount_cents) =
                      (EXCLUDED.order_id, EXCLUDED.event_type, EXCLUDED.occurred_at,
                       EXCLUDED.published_at, EXCLUDED.amount_cents)
                RETURNING event_id
                """, payload).fetchone()
            if stored is None:
                raise ValueError(f"Conflicting payload for event {event.event_id}")
    print(f"Committed batch {batch_id}: received {len(records)} Kafka records", flush=True)


def main():
    spark = SparkSession.builder.appName("Streaming Book Pilot").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    messages = (spark.readStream.format("kafka")
                .option("kafka.bootstrap.servers", "kafka:9092")
                .option("subscribe", "commerce.events")
                .option("startingOffsets", "earliest")
                .option("maxOffsetsPerTrigger", EVENT_LIMIT)
                .load())
    decoded = messages.select(F.col("key").cast("string"), "offset",
                              F.from_json(F.col("value").cast("string"), EVENT).alias("event"))
    query = (decoded.writeStream.option("checkpointLocation", "/work/checkpoint/commerce-pilot")
             .trigger(availableNow=True).foreachBatch(write_batch).start())
    try:
        query.awaitTermination()
    finally:
        spark.stop()


if __name__ == "__main__":
    main()

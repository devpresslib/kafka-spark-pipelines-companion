"""Verify event identity and transaction behavior in a private PostgreSQL table."""

import os

import psycopg


def accept(db, event):
    inserted = db.execute("""
        INSERT INTO ch07_ledger VALUES (%s, %s, %s, %s)
        ON CONFLICT (event_id) DO NOTHING RETURNING event_id
        """, event).fetchone()
    if inserted:
        return "inserted"

    existing = db.execute("""
        SELECT event_id, order_id, occurred_at, amount_cents
        FROM ch07_ledger WHERE event_id = %s
        """, (event[0],)).fetchone()
    if existing != event:
        raise ValueError(f"Conflicting payload for {event[0]}")
    return "duplicate"


def capture(db, stage, expected):
    row = db.execute("""
        SELECT COUNT(*), COUNT(DISTINCT order_id), COALESCE(SUM(amount_cents), 0)
        FROM ch07_ledger
        """).fetchone()
    assert row == expected, row
    print(f"RESULT {stage},{row[0]},{row[1]},{row[2]}", flush=True)


def main():
    first = ("evt-id-1", "ord-id-1", "2025-03-04T09:12:00Z", 2500)
    earlier = ("evt-id-2", "ord-id-1", "2025-03-04T09:08:00Z", 2500)
    with psycopg.connect(os.environ["LAB_PG_DSN"], autocommit=True) as db:
        db.execute("""
            CREATE TEMP TABLE ch07_ledger (
                event_id TEXT PRIMARY KEY,
                order_id TEXT NOT NULL,
                occurred_at TEXT NOT NULL,
                amount_cents INTEGER NOT NULL CHECK (amount_cents > 0)
            )
            """)
        with db.transaction():
            assert accept(db, first) == "inserted"
        capture(db, "first", (1, 1, 2500))

        with db.transaction():
            assert accept(db, first) == "duplicate"
        capture(db, "same-event", (1, 1, 2500))

        with db.transaction():
            assert accept(db, earlier) == "inserted"
        capture(db, "earlier-second-capture", (2, 1, 5000))

        try:
            with db.transaction():
                accept(db, ("evt-id-3", "ord-id-2", "2025-03-04T09:15:00Z", 100))
                accept(db, (*first[:-1], 3500))
        except ValueError as error:
            if str(error) != "Conflicting payload for evt-id-1":
                raise
        else:
            raise AssertionError("Expected the conflicting event to abort its transaction")
        capture(db, "after-conflict-rollback", (2, 1, 5000))


if __name__ == "__main__":
    main()

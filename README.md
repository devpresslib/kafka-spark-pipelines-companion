# Event-Driven Data Pipelines with Kafka and Spark

This companion supports Volume 1. The fictional Northstar Shop publishes order and payment events to Kafka. Spark Structured Streaming reads the events, and PostgreSQL holds a deduplicated ledger and hourly view. All data is synthetic.

## Get started

Install Python 3.11 or later and start Docker with Linux containers and the Compose plugin. From this checkout:

```sh
python lab.py
```

The first run downloads pinned dependencies. The verifier builds Spark and runs the opening, late-message, and replay batches in a fresh stack. It reads 4, 2, and 6 new Kafka deliveries, respectively. The 09:00 UTC capture total increases from 4,200 to 7,300 cents and the replay leaves five distinct ledger events. The verifier compares the computed outputs with the captured CSVs.

Use `python lab.py --keep` to retain a run for inspection, then use the printed project name with `docker compose -p PROJECT ps` and `docker compose -p PROJECT logs`. Use `docker compose -p PROJECT down --volumes` when you no longer need its data. This only removes that project's containers and named volumes. Use `--capture` to regenerate results after all integration assertions pass. Images remain available for future runs. The Compose stack publishes no host ports and uses synthetic container-only credentials.

## Labs by chapter

| Chapter | Run from this checkout | Check |
| --- | --- | --- |
| 1. Follow a late payment | `python lab.py` | [Pipeline CSVs](results/) |
| 2. Event contracts | `python chapters/02/verify_contract.py` | [Producer fixture and observed rows](chapters/02/) |
| 3–4. Kafka partitions and replay | `python chapters/04/verify_log.py` | [Log records](chapters/03/) and [offset/replay evidence](chapters/04/) |
| 5. Spark DataFrame basics | Run the Spark command below for `05/dataframe_lab.py`. Optional argument: `--explain`. | [Capture counts and total](chapters/05/) |
| 6. Windows and watermarks | Run the Spark command below for `06/window_check.py`. | [Window checks](chapters/06/) |
| 7. Event identity and conflicts | Run the PostgreSQL example below. | [Identity checks](chapters/07/) |
| 8. Checkpoint recovery | Run the Spark command below for `08/restart_check.py`. | [Retry proof](chapters/08/) |
| 9. Bounded stream joins | `python chapters/09/run_join.py` | [Join results](chapters/09/) |
| 10. Quarantine and backfill | `python chapters/10/backfill_lab.py` | [Reconciliation outputs](chapters/10/) |
| 11. Export metric snapshots | `python chapters/11/snapshots.py` | [Coverage manifest and captured JSON](chapters/11/) |
| 12. Compare two alerts | `python chapters/12/incident.py` | [Triage decisions](chapters/12/) |

The row in the table for Chapters 3–4 uses the same Kafka-only verifier. Chapters 2, 10, and 12 can also run without Docker. See the corresponding book chapters for the incident capstone and exercises.

### Spark examples (Chapters 5, 6, and 8)

Run one block per chapter. Replace `05/dataframe_lab.py` with the path shown in the table for Chapters 6 or 8. The one-line commands also work in PowerShell.

```sh
docker compose -p ksp-spark build spark
docker compose -p ksp-spark run --rm --no-deps spark /opt/spark/bin/spark-submit --master "local[2]" --conf spark.ui.enabled=false /work/chapters/05/dataframe_lab.py
docker compose -p ksp-spark down --volumes
```

### PostgreSQL example (Chapter 7)

```sh
docker compose -p ksp-identity build spark
docker compose -p ksp-identity up -d --wait postgres
docker compose -p ksp-identity run --rm --no-deps spark /opt/book-venv/bin/python /work/chapters/07/identity_check.py
docker compose -p ksp-identity down --volumes
```

## Shared code and metric contract

- `events/` holds the opening and late-event files.
- `compose.yaml` and `Dockerfile` pin Kafka 4.1.2, Spark 4.0.1, and PostgreSQL 17.12.
- `stream.py` reads Kafka and commits a Spark micro-batch to PostgreSQL.
- `sql/schema.sql` defines the ledger and view. `sql/hourly.sql` queries the result.
- `chapters/11/expected_snapshots.json` is the versioned incident fixture for a later volume's read-only agent.

A Kafka record key groups deliveries by order ID. A stable event ID identifies a ledger event. Hourly metrics use a half-open interval in UTC. They count distinct order IDs for each event type and sum captured cents across unique capture events. A zero expresses an observed amount. The Chapter 11 synthetic manifest adds coverage evidence for interpreting it.

The default Spark job runs on two local threads with a bounded teaching sink. With three Kafka partitions and the reading options used in the lab, the small fixture is safe to collect in the driver. The labs exercise correctness and recovery on fixed inputs.

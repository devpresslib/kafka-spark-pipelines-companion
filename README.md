# Event-Driven Data Pipelines with Kafka and Spark

This is the companion lab for Volume 1. The fictional Northstar Shop publishes order and payment events to Kafka. Spark Structured Streaming reads the events, and PostgreSQL holds a deduplicated event ledger and hourly query view. The first lab runs without cloud accounts or API keys.

## Run the pilot

Start Docker with Linux container support and install Python 3.11 or later on the host. From this repository root, run:

```shell
python lab.py
```

The verifier builds the Spark lab image, starts an isolated Compose project, runs the opening and late-message batches, then re-delivers both batches. It compares newly computed results with the saved CSVs and removes the containers and named volumes it created. Images remain available for future reader runs. The first run downloads pinned container and library dependencies.

Use `python lab.py --capture` to regenerate the CSVs after all checks pass. The verifier checks that Spark consumes only the 4, 2, and 6 newly published records in the three stages. Use `python lab.py --keep` if you want to inspect the containers and the checkpoint after the run. The script prints the unique Compose project name. From this repository, use `docker compose -p PROJECT ps` or `docker compose -p PROJECT logs` with that name. When you no longer need that lab's data, remove its containers and volumes with `docker compose -p PROJECT down --volumes`.

The workflow uses its own generated Compose project name, so it does not reset your other databases. Container-only PostgreSQL credentials in the Compose file are synthetic lab settings. The lab publishes no service ports to the host.

## Repository map

- `events/` holds the two deterministic synthetic input files.
- `compose.yaml` and `Dockerfile` define the Docker environment.
- `stream.py` reads Kafka and commits a micro-batch with PySpark and Psycopg.
- `sql/schema.sql` defines the ledger and hourly view. `sql/hourly.sql` is the chapter's check query.
- `results/` contains CSVs captured from successful runs.

Each event has one stable `event_id` and an order-level Kafka key. The pilot counts distinct order IDs by UTC event hour and measures captured payment cents. A zero counts no recorded captures in the observed rows. The newest received event or publication timestamp does not prove that the upstream feed is complete.

The Spark process runs on two local threads, and its bounded pedagogical sink collects at most 1,000 records per micro-batch into the driver. The lab covers correctness and recoverability on its fixed input. It does not measure distributed throughput.

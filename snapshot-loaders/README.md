# Oracle Debezium Backfill Snapshot Loader

Loads one or more Oracle tables to Kafka using Debezium-style Avro envelopes.
It is intended for bulk backfills alongside an Oracle Debezium CDC connector
running with `snapshot.mode: no_data`.

## Flow

```text
Oracle tables
   |
   |-- table job: IBASCOA2.G_DOCUMENT -> c1.IBASCOA2.G_DOCUMENT.BACKFILL
   |-- table job: IBASCOA2.G_BILL     -> c1.IBASCOA2.G_BILL.BACKFILL
   |
Kafka topics with Debezium-compatible Avro records
   |
Flink/Iceberg/JDBC sink deduped by table PK and CDC ordering
```

## Pre-flight

1. Start or verify the Debezium connector is running with `snapshot.mode: no_data`
   before the custom backfill, if you need to capture changes that happen while
   the loader is running.

2. Make sure the Oracle user can read every target table.

The loader performs normal current reads and does not require long undo
retention.

## Configuring Tables

Global Oracle, Kafka, producer, and worker settings stay at the top of
`config.yaml`. Backfill targets live under `tables:`.

```yaml
tables:
  - schema: IBASCOA2
    table: G_DOCUMENT
    pk: DOCUMENT_ID
    chunk_column: DOCUMENT_ID
    kafka_topic: "c1.IBASCOA2.G_DOCUMENT.BACKFILL"
    chunk_size: 500000
    columns:
      - DOCUMENT_ID
      - FISCAL_YEAR_ID
      - DOCUMENT_DATE
    partitions:
      DOC_YR29: 29
      DOC_YR30: 30

  - schema: IBASCOA2
    table: G_BILL
    pk: BILL_ID
    chunk_column: BILL_ID
    kafka_topic: "c1.IBASCOA2.G_BILL.BACKFILL"
    chunk_size: 200000
```

For each table, `kafka_topic` defaults to `c1.<schema>.<table>.BACKFILL`.
The loader tries to load `<topic>-key` and `<topic>-value` from Schema
Registry. If the subject exists, that exact schema is used. If it does not
exist, the loader uses the exact inline/file schema configured for the table
and registers it under the configured subject.

Configure exact subjects and schemas like this:

```yaml
key_subject: c1.IBASCOA2.G_BILL.BACKFILL-key
value_subject: c1.IBASCOA2.G_BILL.BACKFILL-value

key_schema:
  type: record
  name: Key
  namespace: c1.IBASCOA2.G_BILL.BACKFILL
  fields:
    - name: BILL_ID
      type: long

value_schema:  # paste the full Debezium Envelope schema here
  type: record
  name: Envelope
  namespace: c1.IBASCOA2.G_BILL.BACKFILL
  fields:
    ...
```

You can also keep large schemas in files:

```yaml
key_schema_file: schemas/G_BILL.key.avsc
value_schema_file: schemas/G_BILL.value.avsc
```

If you already know the Schema Registry IDs and want produced messages to carry
those exact IDs, set them directly:

```yaml
key_schema_id: 123
value_schema_id: 124
```

When `key_schema_id` or `value_schema_id` is set, that side uses the schema
looked up by ID and does not register a new subject version. `value_schema_id`
must point to the full Debezium Envelope schema.

If no existing subject and no exact inline/file schema are available, the loader
generates fallback schemas from Oracle metadata.

## Running

```bash
docker build -t snapshot-loader .

docker run --rm \
  -e ORACLE_PASSWORD='...' \
  -v snapshot-data:/data \
  --network kafka-net \
  snapshot-loader
```

Container logs use `TZ=Asia/Dhaka` and include the timezone offset in each
timestamp. Rebuild the image after Dockerfile changes:

```bash
docker compose build snapshot-loader
```

Useful options:

```bash
python loader.py --dry-run
python loader.py --resume
python loader.py --workers 32
python loader.py --tables G_DOCUMENT,G_BILL
python loader.py --partitions DOC_YR29,DOC_YR30
```

Progress logs include exact chunk status:

```text
Progress chunks=2,640/2,641 (99.962%) remaining=1 pending=0 running=1 failed=0 rows=1,527,538,286 row_rate=0/s chunk_rate=0.00/m eta≈unknown
```

## Checkpointing

Progress is stored in SQLite at `checkpoint_db`. The checkpoint is table-aware:
each row is keyed by `(table_id, chunk_id)`, so multiple tables can share one
checkpoint database safely.

```bash
sqlite3 /data/snapshot_checkpoint.db \
  "SELECT table_id, partition_name, status, COUNT(*), SUM(rows_done)
   FROM snapshot_chunks GROUP BY 1,2,3 ORDER BY 1,2,3"
```

Starting without `--resume` replans and replaces checkpoint rows for the
selected tables. Running with `--resume` retries unfinished chunks.

## Notes

- `chunk_column` must be numeric because chunk ranges are planned with
  `MIN`, `MAX`, and `BETWEEN`.
- Partition names are Oracle partition names used in `PARTITION (...)`.
- For composite keys, set `pk` as a list and choose one numeric `chunk_column`.
- Exact Schema Registry schemas are strongly preferred when the backfill topic
  will later be unioned with live Debezium CDC records.

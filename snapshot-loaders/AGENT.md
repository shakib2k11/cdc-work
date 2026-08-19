# Project Agent Guide

This project is an Oracle snapshot/backfill loader for Debezium-style CDC flows. It reads configured Oracle tables, emits Debezium-compatible Avro records to Kafka, and tracks chunk progress in SQLite so large backfills can resume safely.

## Current Design

- Multi-table backfill is configured through `tables` in `config.yaml`.
- Table topics default to `c1.<SCHEMA>.<TABLE>.BACKFILL`.
- Reads are normal current Oracle reads. There is no `snapshot_scn`, `AS OF SCN`, or flashback-query behavior.
- Each table is represented by `TableConfig` in `config.py`.
- Chunk planning and execution are table-aware. Checkpoints are stored in the SQLite `snapshot_chunks` table.
- Workers use one Oracle connection and one Kafka producer per process.

## Schema Handling

Schema resolution for each table supports, in order:

1. Explicit Schema Registry IDs: `key_schema_id`, `value_schema_id`
2. Existing Schema Registry subjects: `key_subject`, `value_subject`
3. Inline/file schemas: `key_schema`, `value_schema`, `key_schema_file`, `value_schema_file`
4. Generated schemas from Oracle table metadata

When schema IDs are configured, payloads are written with Confluent wire format using that exact ID. IDs must already exist in Schema Registry.

When subjects are configured without IDs, the loader uses the exact configured subject name. The latest subject schema is used; version pinning is not part of the current design.

`value_schema_id` must point to the full Debezium `Envelope` schema, not only the inner `Value` record.

Generated key schemas are non-nullable. If a primary-key value is null, the loader should fail instead of emitting a nullable key.

Oracle `NUMBER(p,s)` with `s > 0` is mapped like Debezium `decimal.handling.mode=precise`: Avro `bytes` with `logicalType: decimal`, `precision`, and `scale`.

Oracle defaults are integrated into generated Avro schemas where available, for example a nullable string default may appear as:

```yaml
type:
  - type: string
    connect.default: N
  - "null"
default: N
```

## Operational Notes

- `chunk_column` must be numeric.
- Optional per-table `where` clauses narrow both planning and row extraction.
- If backfill config changes materially, replan chunks instead of blindly using an old checkpoint database.
- `--resume` is intended for continuing interrupted work and should reset stale `running` chunks before processing.
- Progress is chunk-based first and row-based second. Completion must be based on `done == total`, not rounded percentage output.
- Local shells may not have all runtime dependencies installed. Docker is the most reliable execution environment.

## Common Commands

Dry-run the configured plan:

```bash
docker compose run --rm snapshot-loader --config config.yaml --dry-run
```

Run the loader:

```bash
docker compose up snapshot-loader
```

Resume from checkpoints:

```bash
docker compose run --rm snapshot-loader --config config.yaml --resume
```

Check Python syntax after code changes:

```bash
python -m py_compile config.py envelope.py loader.py oracle_sql.py planner.py pool.py progress.py schema_id_serializer.py
```

Inspect progress from the checkpoint database:

```sql
SELECT COUNT(*) AS total_chunks,
       SUM(CASE WHEN status='done' THEN 1 ELSE 0 END) AS done_chunks,
       SUM(CASE WHEN status='pending' THEN 1 ELSE 0 END) AS pending_chunks,
       SUM(CASE WHEN status='running' THEN 1 ELSE 0 END) AS running_chunks,
       SUM(CASE WHEN status='failed' THEN 1 ELSE 0 END) AS failed_chunks,
       ROUND(100.0 * SUM(CASE WHEN status='done' THEN 1 ELSE 0 END) / COUNT(*), 3) AS pct_done,
       COALESCE(SUM(rows_done), 0) AS rows_done
FROM snapshot_chunks;
```

Find unfinished chunks:

```sql
SELECT table_name, partition_name, lo, hi, status, rows_done, error
FROM snapshot_chunks
WHERE status <> 'done'
ORDER BY table_name, partition_name, lo
LIMIT 20;
```

## File Map

- `config.py`: configuration models and defaults
- `config.yaml`: runtime table, Kafka, Oracle, and schema settings
- `loader.py`: CLI entrypoint and logging setup
- `planner.py`: Oracle chunk planning
- `pool.py`: multiprocessing execution and Kafka production
- `progress.py`: SQLite checkpoint/progress bookkeeping
- `envelope.py`: Debezium-style Avro schema and payload conversion
- `schema_id_serializer.py`: Confluent wire-format serializer for configured schema IDs
- `oracle_sql.py`: Oracle table SQL helpers
- `docker-compose.yml`: container runtime wiring
- `Dockerfile`: image build and runtime dependencies

## Guardrails

- Do not reintroduce `snapshot_scn` or `AS OF SCN` unless explicitly requested.
- Do not assume Schema Registry IDs can be created by config; an ID references an existing registered schema.
- Keep schema behavior compatible with Debezium Oracle CDC topics.
- Keep changes scoped to the multi-table backfill path unless the user asks for wider refactoring.
- Avoid committing generated checkpoint data or runtime output.

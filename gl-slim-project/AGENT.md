# Project Agent Guide

This project is a Flink CDC slimming job for `G_GENERAL_LEDGER`. It consumes the
full Debezium Avro CDC topic, keeps only meaningful general-ledger key changes,
and emits a compacted slim topic for downstream jobs.

## Goal

```text
Debezium
   |
   v
c1.IBASCOA2.G_GENERAL_LEDGER
   |
   v
GL Slim Flink Job
   |
keyBy(GENERAL_LEDGER_ID)
   |
compare FISCAL_YEAR_ID + CODING_BLOCK_ID
   |
same -> drop
changed -> c1.IBASCOA2.G_GENERAL_LEDGER.FLINK
```

## Current Behavior

- Input topic defaults to `c1.IBASCOA2.G_GENERAL_LEDGER`.
- Output topic defaults to `c1.IBASCOA2.G_GENERAL_LEDGER.FLINK`.
- Consumer group defaults to `flink-general-ledger-slim`.
- The job deserializes Debezium Avro envelopes from Schema Registry.
- For create/read/update records, it reads the `after` row.
- For delete records, it reads the `before` row and emits a tombstone when state
  exists for the key.
- Flink keyed state is keyed by `GENERAL_LEDGER_ID`.
- State stores only `FISCAL_YEAR_ID` and `CODING_BLOCK_ID`.
- A record is emitted when this key has no previous state or either relevant
  field changes.
- Updates to unrelated columns such as amount/budget/actual fields are dropped.

## Output Contract

The output is intentionally slim and is not a Debezium envelope.

Key schema:

```text
c1.IBASCOA2.GeneralLedgerSlimKey
GENERAL_LEDGER_ID: long
```

Value schema:

```text
c1.IBASCOA2.GeneralLedgerSlim
GENERAL_LEDGER_ID: long
FISCAL_YEAR_ID: nullable long
CODING_BLOCK_ID: nullable long
```

With the default Confluent `TopicNameStrategy`, the output subjects are:

```text
c1.IBASCOA2.G_GENERAL_LEDGER.FLINK-key
c1.IBASCOA2.G_GENERAL_LEDGER.FLINK-value
```

The output topic must be compacted because deletes are represented as Kafka
tombstones.

## Configuration

Runtime configuration is provided through environment variables in
`docker-compose.yml`:

- `BOOTSTRAP_SERVERS`
- `SCHEMA_REGISTRY_URL`
- `SOURCE_TOPIC`
- `TARGET_TOPIC`
- `GROUP_ID`

Keep the job table-specific unless the user explicitly asks for multi-table
support.

## Guardrails

- Do not forward the full Debezium envelope to the slim topic.
- Do not include unrelated `G_GENERAL_LEDGER` columns in the slim value unless
  the downstream contract changes.
- Keep change detection limited to `FISCAL_YEAR_ID` and `CODING_BLOCK_ID`.
- Preserve tombstone behavior for deletes.
- Keep the target topic compacted.
- Avoid committing `target/`, checkpoints, savepoints, or generated runtime
  data.

## Validation

Preferred checks:

```bash
docker compose config --quiet
docker compose build
```

If Maven is installed locally:

```bash
mvn -DskipTests package
```

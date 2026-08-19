# Project Agent Guide

This project is a temporary Flink reconciliation layer for Oracle Debezium CDC
migrations. It merges one Debezium `.TEMP` topic with one custom `.BACKFILL`
topic and outputs a final production topic while preserving the original
Confluent Avro key/value bytes.

## Core Rules

- Do not Avro-serialize output records again.
- Do not register new Schema Registry subjects for the output topic.
- Decode the value only to inspect Debezium `source.scn` or `source.commit_scn`.
- Key reconciliation by the original Kafka key bytes, represented internally as
  Base64 for Flink keyed state.
- CDC is authoritative and is always emitted.
- Track both `cdc-seen` and latest CDC SCN per key.
- Current backfill records have `source.scn=null` and `source.commit_scn=null`.
- Missing-SCN backfill is a baseline row: emit it only if no CDC has been seen
  for that key yet.
- If a future backfill carries a real SCN, drop it when CDC for the same key has
  already reached that SCN or beyond.
- Keep `backfill.default.scn` blank unless the user explicitly provides a real
  externally-known snapshot SCN.

## Expected Flow

```text
<TABLE>.TEMP
c1.<SCHEMA>.<TABLE>.BACKFILL
        |
        v
Flink keyed suppression
        |
        v
c1.<SCHEMA>.<TABLE>
```

## Files

- `pom.xml`: Maven build and Flink/Confluent dependencies
- `src/main/resources/application.properties`: runtime config
- `ReconcileJob.java`: Flink entrypoint
- `RawKafkaRecordDeserializer.java`: raw Kafka consume plus SCN extraction
- `DebeziumScnExtractor.java`: Confluent Avro decode for `source.scn`
- `ReconciliationFunction.java`: keyed CDC/backfill suppression logic
- `PassthroughKafkaSerializer.java`: raw byte Kafka output
- `docker-compose.yml`: local/container Flink runtime
- `Dockerfile`: builds the shaded job jar into a Flink image

## Guardrails

- Keep this project table-pair oriented. For multiple tables, run one job
  instance per table unless the user asks for a multi-table job.
- Keep output byte-for-byte compatible with the original input payloads.
- Do not introduce global sorting; the intended design is keyed suppression.
- Do not pretend current-read backfill has an Oracle SCN. It does not.
- Keep Schema Registry ID preservation explicit in docs and code comments.
- Avoid committing checkpoints, savepoints, logs, or build output.

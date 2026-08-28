# General Ledger Slim Flink Job

This project creates a compacted slim CDC stream for `G_GENERAL_LEDGER`.

The source Debezium topic contains full row-change events. This job keeps only
changes where the general-ledger mapping actually changes:

- `FISCAL_YEAR_ID`
- `CODING_BLOCK_ID`

Everything else is dropped.

## Flow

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
   /                         \
same                        changed
 |                             |
DROP                          v
                      compacted Kafka topic
                             |
                             v
              c1.IBASCOA2.G_GENERAL_LEDGER.FLINK
                             |
                             v
                    downstream/main Flink job
```

## Behavior

For each `GENERAL_LEDGER_ID`, Flink stores the last emitted:

```text
FISCAL_YEAR_ID
CODING_BLOCK_ID
```

The job emits a slim record when:

- this is the first event seen for the `GENERAL_LEDGER_ID`;
- `FISCAL_YEAR_ID` changes;
- `CODING_BLOCK_ID` changes;
- a delete arrives for a key that exists in state.

The job drops updates where those values did not change.

For Debezium operations:

- `c`, `r`, `u`: read from `after`
- `d`: read from `before`, emit a tombstone, and clear state
- Debezium tombstone records with `value=null` are ignored

## Topics

Default source topic:

```text
c1.IBASCOA2.G_GENERAL_LEDGER
```

Default target topic:

```text
c1.IBASCOA2.G_GENERAL_LEDGER.FLINK
```

Default consumer group:

```text
flink-general-ledger-slim
```

## Output Schema

The output is a slim Avro record, not a Debezium envelope.

Key:

```json
{
  "type": "record",
  "name": "GeneralLedgerSlimKey",
  "namespace": "c1.IBASCOA2",
  "fields": [
    {"name": "GENERAL_LEDGER_ID", "type": "long"}
  ]
}
```

Value:

```json
{
  "type": "record",
  "name": "GeneralLedgerSlim",
  "namespace": "c1.IBASCOA2",
  "fields": [
    {"name": "GENERAL_LEDGER_ID", "type": "long"},
    {"name": "FISCAL_YEAR_ID", "type": ["null", "long"], "default": null},
    {"name": "CODING_BLOCK_ID", "type": ["null", "long"], "default": null}
  ]
}
```

With Confluent's default `TopicNameStrategy`, the output subjects are:

```text
c1.IBASCOA2.G_GENERAL_LEDGER.FLINK-key
c1.IBASCOA2.G_GENERAL_LEDGER.FLINK-value
```

## Create Target Topic

Create the target topic once with log compaction enabled:

```bash
kafka-topics \
  --bootstrap-server kafka-cdc-1:9092,kafka-cdc-2:9092,kafka-cdc-3:9092 \
  --create \
  --topic c1.IBASCOA2.G_GENERAL_LEDGER.FLINK \
  --partitions 12 \
  --replication-factor 3 \
  --config cleanup.policy=compact \
  --config compression.type=producer
```

If the topic already exists, verify:

```bash
kafka-configs \
  --bootstrap-server kafka-cdc-1:9092,kafka-cdc-2:9092,kafka-cdc-3:9092 \
  --entity-type topics \
  --entity-name c1.IBASCOA2.G_GENERAL_LEDGER.FLINK \
  --describe
```

## Configuration

The Docker Compose file provides runtime settings through environment
variables:

```yaml
BOOTSTRAP_SERVERS: kafka-cdc-1:9092,kafka-cdc-2:9092,kafka-cdc-3:9092
SCHEMA_REGISTRY_URL: http://schema-registry-cdc:8081
SOURCE_TOPIC: c1.IBASCOA2.G_GENERAL_LEDGER
TARGET_TOPIC: c1.IBASCOA2.G_GENERAL_LEDGER.FLINK
GROUP_ID: flink-general-ledger-slim
```

## Run

From the project directory:

```bash
mkdir -p flink-checkpoints flink-savepoints
docker compose up -d --build
```

Flink UI:

```text
http://<docker-host>:8081
```

Logs:

```bash
docker compose logs -f jobmanager
docker compose logs -f taskmanager
```

Stop:

```bash
docker compose down
```

## Monitor

Check consumer lag:

```bash
kafka-consumer-groups \
  --bootstrap-server kafka-cdc-1:9092,kafka-cdc-2:9092,kafka-cdc-3:9092 \
  --group flink-general-ledger-slim \
  --describe
```

The job is healthy when:

- Flink job state is `RUNNING`;
- checkpoints are completing;
- source topic lag is stable or decreasing;
- target compacted topic receives records only for relevant changes.

## Notes

- Start from `earliest` when building the initial slim state.
- If you start from `latest`, the job only knows changes after startup.
- The output topic is compacted, so the latest slim value per
  `GENERAL_LEDGER_ID` is retained.
- Deletes emit Kafka tombstones to remove keys from the compacted output.

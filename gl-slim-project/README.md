# General Ledger Slim Flink Job

Builds and runs entirely with Docker Compose.

## Start

```bash
mkdir -p flink-checkpoints flink-savepoints
docker compose up -d --build
```

Flink UI:

```text
http://<docker-host>:8081
```

## Logs

```bash
docker compose logs -f jobmanager
docker compose logs -f taskmanager
```

## Target Kafka topic

Create this topic once with compaction enabled:

```bash
kafka-topics \
  --bootstrap-server kafka-cdc-1:9092 \
  --create \
  --topic c1.IBASCOA2.G_GENERAL_LEDGER.FLINK \
  --partitions 12 \
  --replication-factor 3 \
  --config cleanup.policy=compact
```

The job emits only when one of these changes:

- GENERAL_LEDGER_ID
- FISCAL_YEAR_ID
- CODING_BLOCK_ID

Updates only to fields such as BUDGET or ACTUAL are suppressed.

# CDC Topic Reconciler

Flink job for temporarily reconciling a Debezium CDC topic and a custom backfill
topic into one final Kafka topic.

It is designed for this migration shape:

```text
G_DOCUMENT.TEMP
        |
        |         c1.IBASCOA2.G_DOCUMENT.BACKFILL
        |                  |
        +------------------+
                 |
              Flink
          keyBy(Kafka key)
          remember latest CDC SCN
          suppress stale backfill
                 |
                 v
        c1.IBASCOA2.G_DOCUMENT
```

The sink does not Avro-serialize the output again. It forwards the original
Confluent wire-format Kafka key/value bytes to the output topic, so the schema
ID already embedded in each payload is preserved.

Kafka compression is still applied by the sink producer. The job defaults the
output producer to `compression.type=lz4`; raw byte passthrough preserves Avro
payload bytes and Schema Registry IDs, not the source topic's Kafka batch
compression.

## Behavior

For every Kafka key:

- CDC records are always emitted.
- CDC records update Flink state with the greatest observed `source.scn`.
- If `source.scn` is missing, the job falls back to `source.commit_scn`.
- The job also remembers whether any CDC has been seen for the key.
- Your `.BACKFILL` records have `source.scn=null` and `source.commit_scn=null`,
  so they are treated as baseline records.
- A missing-SCN backfill record is emitted only when no CDC has been seen for
  that key yet.
- If CDC has already been seen for that key, later missing-SCN backfill is
  dropped.
- `backfill.default.scn` should stay blank for this current-read backfill. Set
  it only if a future backfill stream carries a real snapshot SCN externally.

This is not a global sort of billions of records. It is keyed conflict
suppression. If backfill is emitted first and CDC arrives later, the downstream
consumer sees the CDC later, so CDC wins. If CDC arrives first, later backfill is
dropped because your backfill row has no SCN that can prove it is newer.

## Schema Registry

The job decodes values only to inspect `source.scn` or `source.commit_scn`.
It writes `event.keyBytes` and `event.valueBytes` directly to the output topic.

That means it does not register:

```text
c1.IBASCOA2.G_DOCUMENT-key
c1.IBASCOA2.G_DOCUMENT-value
```

For the cleanest output, configure the backfill producer to use the same schema
IDs or subjects as the TEMP topic:

```yaml
key_subject: G_DOCUMENT.TEMP-key
value_subject: G_DOCUMENT.TEMP-value
```

Then CDC and backfill records copied to `c1.IBASCOA2.G_DOCUMENT` carry the same
Schema Registry IDs.

## Configuration

Default config lives at:

```text
src/main/resources/application.properties
```

Current defaults:

```properties
kafka.bootstrap.servers=kafka-cdc-1:9092,kafka-cdc-2:9092,kafka-cdc-3:9092
schema.registry.url=http://schema-registry-cdc:8081
cdc.topic=G_DOCUMENT.TEMP
backfill.topic=c1.IBASCOA2.G_DOCUMENT.BACKFILL
output.topic=c1.IBASCOA2.G_DOCUMENT
output.partition=
output.topic.partitions=
output.topic.replication.factor=3
output.topic.admin.timeout.ms=30000
group.id=cdc-topic-reconciler-g-document
sink.compression.type=lz4
```

Leave `output.partition` blank to let Kafka choose the partition from the key.
Set it to a numeric partition, for example `output.partition=0`, to force all
output records to that Kafka partition.

Leave `output.topic.partitions` blank to skip topic creation and partition
validation. Set it to a number, for example `output.topic.partitions=12`, to
make the job create the output topic if it is missing and verify that an
existing output topic already has exactly that partition count.

`output.partition` and `output.topic.partitions` are different settings:

- `output.partition=0` means every output record is written to Kafka partition
  `0`.
- `output.topic.partitions=12` means the topic must have `12` partitions.

For another table, run another job instance with a different config file,
`group.id`, input topics, output topic, and checkpoint directory.

## Build

```bash
mvn -DskipTests package
```

## Run With Docker Compose

```bash
docker compose build
docker compose up
```

The compose file uses host bind mounts for checkpoint and RocksDB data:

```text
./checkpoint-data -> /checkpoint-data
./rocksdb-data    -> /rocksdb
```

By default, containers run as `root` so those bind-mounted folders are writable
on Linux hosts. To run as a specific host user instead, create `.env`:

```bash
FLINK_CONTAINER_USER=1000:1000
```

Then make the folders writable by that same user before starting:

```bash
mkdir -p checkpoint-data rocksdb-data
chown -R 1000:1000 checkpoint-data rocksdb-data
```

Flink UI is exposed on:

```text
http://localhost:8082
```

The compose file joins the existing external Docker network:

```text
ibas-stream-network
```

## Run On An Existing Flink Cluster

```bash
flink run \
  -c bd.gov.ibas.cdc.reconcile.ReconcileJob \
  target/cdc-topic-reconciler-1.0.0.jar \
  --config src/main/resources/application.properties
```

You can override individual properties from the CLI:

```bash
flink run \
  -c bd.gov.ibas.cdc.reconcile.ReconcileJob \
  target/cdc-topic-reconciler-1.0.0.jar \
  --config /path/to/g-document.properties \
  --parallelism 64 \
  --starting.offsets committed-earliest
```

## Important Notes

- Kafka keys are required. The job fails fast if an input record has a null or
  empty key.
- Debezium delete tombstones with null values are passed through. Their delete
  envelope record should arrive first and update CDC state.
- Start the Debezium TEMP connector before the custom backfill if you need to
  capture changes that happen while backfill is running.
- Use RocksDB and incremental checkpoints for high-cardinality tables.
- If `sink.delivery.guarantee=exactly_once`, checkpointing must stay enabled and
  the transactional ID prefix must be unique per running job.

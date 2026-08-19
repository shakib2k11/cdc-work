package bd.gov.ibas.cdc.reconcile;

import org.apache.flink.api.common.serialization.DeserializationSchema;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.connector.kafka.source.reader.deserializer.KafkaRecordDeserializationSchema;
import org.apache.flink.util.Collector;
import org.apache.kafka.clients.consumer.ConsumerRecord;

import java.io.IOException;
import java.util.Arrays;
import java.util.Base64;

public class RawKafkaRecordDeserializer implements KafkaRecordDeserializationSchema<ReconcileEvent> {
    private final String cdcTopic;
    private final String backfillTopic;
    private final String schemaRegistryUrl;
    private final Long backfillDefaultScn;
    private transient DebeziumScnExtractor scnExtractor;

    public RawKafkaRecordDeserializer(
            String cdcTopic,
            String backfillTopic,
            String schemaRegistryUrl,
            Long backfillDefaultScn) {
        this.cdcTopic = cdcTopic;
        this.backfillTopic = backfillTopic;
        this.schemaRegistryUrl = schemaRegistryUrl;
        this.backfillDefaultScn = backfillDefaultScn;
    }

    @Override
    public void open(DeserializationSchema.InitializationContext context) {
        this.scnExtractor = new DebeziumScnExtractor(schemaRegistryUrl);
    }

    @Override
    public void deserialize(ConsumerRecord<byte[], byte[]> record, Collector<ReconcileEvent> out) throws IOException {
        SourceType sourceType = sourceType(record.topic());
        byte[] keyBytes = copy(record.key());
        if (keyBytes == null || keyBytes.length == 0) {
            throw new IOException("Kafka key is required for reconciliation: topic="
                    + record.topic() + ", partition=" + record.partition() + ", offset=" + record.offset());
        }

        byte[] valueBytes = copy(record.value());
        Long scn = extractor().extractScn(record.topic(), valueBytes);
        if (sourceType == SourceType.BACKFILL && scn == null) {
            scn = backfillDefaultScn;
        }

        out.collect(new ReconcileEvent(
                sourceType,
                Base64.getEncoder().encodeToString(keyBytes),
                keyBytes,
                valueBytes,
                scn,
                record.topic(),
                record.partition(),
                record.offset(),
                record.timestamp()));
    }

    @Override
    public TypeInformation<ReconcileEvent> getProducedType() {
        return TypeInformation.of(ReconcileEvent.class);
    }

    private SourceType sourceType(String topic) throws IOException {
        if (cdcTopic.equals(topic)) {
            return SourceType.CDC;
        }
        if (backfillTopic.equals(topic)) {
            return SourceType.BACKFILL;
        }
        throw new IOException("Unexpected input topic: " + topic);
    }

    private DebeziumScnExtractor extractor() {
        if (scnExtractor == null) {
            scnExtractor = new DebeziumScnExtractor(schemaRegistryUrl);
        }
        return scnExtractor;
    }

    private static byte[] copy(byte[] bytes) {
        return bytes == null ? null : Arrays.copyOf(bytes, bytes.length);
    }
}

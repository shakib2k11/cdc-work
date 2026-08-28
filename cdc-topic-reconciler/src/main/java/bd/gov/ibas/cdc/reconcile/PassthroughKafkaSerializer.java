package bd.gov.ibas.cdc.reconcile;

import org.apache.flink.connector.kafka.sink.KafkaRecordSerializationSchema;
import org.apache.flink.connector.kafka.sink.KafkaRecordSerializationSchema.KafkaSinkContext;
import org.apache.kafka.clients.producer.ProducerRecord;

public class PassthroughKafkaSerializer implements KafkaRecordSerializationSchema<ReconcileEvent> {
    private final String outputTopic;
    private final Integer outputPartition;

    public PassthroughKafkaSerializer(String outputTopic, Integer outputPartition) {
        this.outputTopic = outputTopic;
        this.outputPartition = outputPartition;
    }

    @Override
    public ProducerRecord<byte[], byte[]> serialize(
            ReconcileEvent event,
            KafkaSinkContext context,
            Long timestamp) {
        Long outputTimestamp = event.getKafkaTimestamp() >= 0 ? event.getKafkaTimestamp() : timestamp;
        return new ProducerRecord<>(
                outputTopic,
                outputPartition,
                outputTimestamp,
                event.getKeyBytes(),
                event.getValueBytes());
    }
}

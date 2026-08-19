package bd.gov.ibas.cdc.reconcile;

import io.confluent.kafka.serializers.KafkaAvroDeserializer;
import org.apache.avro.generic.GenericRecord;
import org.apache.kafka.common.errors.SerializationException;

import java.io.IOException;
import java.io.Serializable;
import java.util.HashMap;
import java.util.Map;

public class DebeziumScnExtractor implements Serializable {
    private final String schemaRegistryUrl;
    private transient KafkaAvroDeserializer deserializer;

    public DebeziumScnExtractor(String schemaRegistryUrl) {
        this.schemaRegistryUrl = schemaRegistryUrl;
    }

    public Long extractScn(String topic, byte[] valueBytes) throws IOException {
        if (valueBytes == null || valueBytes.length == 0) {
            return null;
        }

        Object decoded;
        try {
            decoded = deserializer().deserialize(topic, valueBytes);
        } catch (SerializationException ex) {
            throw new IOException("Unable to deserialize Avro value from topic " + topic, ex);
        }

        if (!(decoded instanceof GenericRecord envelope)) {
            return null;
        }

        Object source = envelope.get("source");
        if (!(source instanceof GenericRecord sourceRecord)) {
            return null;
        }

        Long scn = asLong(sourceRecord.get("scn"));
        if (scn != null) {
            return scn;
        }
        return asLong(sourceRecord.get("commit_scn"));
    }

    private KafkaAvroDeserializer deserializer() {
        if (deserializer == null) {
            Map<String, Object> config = new HashMap<>();
            config.put("schema.registry.url", schemaRegistryUrl);
            config.put("specific.avro.reader", false);
            deserializer = new KafkaAvroDeserializer();
            deserializer.configure(config, false);
        }
        return deserializer;
    }

    private static Long asLong(Object value) {
        if (value == null) {
            return null;
        }
        if (value instanceof Number number) {
            return number.longValue();
        }
        if (value instanceof CharSequence chars) {
            String text = chars.toString().trim();
            return text.isEmpty() ? null : Long.parseLong(text);
        }
        return Long.parseLong(value.toString());
    }
}

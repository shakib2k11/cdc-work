package bd.gov.finance.cdc;

import io.confluent.kafka.serializers.KafkaAvroDeserializer;
import io.confluent.kafka.serializers.KafkaAvroSerializer;
import org.apache.avro.Schema;
import org.apache.avro.generic.GenericData;
import org.apache.avro.generic.GenericRecord;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.serialization.SerializationSchema;
import org.apache.flink.api.common.state.ValueState;
import org.apache.flink.api.common.state.ValueStateDescriptor;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.connector.base.DeliveryGuarantee;
import org.apache.flink.connector.kafka.sink.KafkaRecordSerializationSchema;
import org.apache.flink.connector.kafka.sink.KafkaSink;
import org.apache.flink.connector.kafka.source.KafkaSource;
import org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializer;
import org.apache.flink.connector.kafka.source.reader.deserializer.KafkaRecordDeserializationSchema;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.KeyedProcessFunction;
import org.apache.flink.util.Collector;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.producer.ProducerRecord;

import java.io.Serializable;
import java.util.HashMap;
import java.util.Map;
import java.util.Objects;

public class GeneralLedgerSlimJob {

    private static final String OUTPUT_VALUE_SCHEMA = """
        {
          "type":"record",
          "name":"GeneralLedgerSlim",
          "namespace":"c1.IBASCOA2",
          "fields":[
            {"name":"GENERAL_LEDGER_ID","type":"long"},
            {"name":"FISCAL_YEAR_ID","type":["null","long"],"default":null},
            {"name":"CODING_BLOCK_ID","type":["null","long"],"default":null}
          ]
        }
        """;

    private static final String OUTPUT_KEY_SCHEMA = """
        {
          "type":"record",
          "name":"GeneralLedgerSlimKey",
          "namespace":"c1.IBASCOA2",
          "fields":[
            {"name":"GENERAL_LEDGER_ID","type":"long"}
          ]
        }
        """;

    public static void main(String[] args) throws Exception {
        JobProperties config = JobProperties.load(args);
        String bootstrapServers = config.get(
                "kafka.bootstrap.servers",
                "BOOTSTRAP_SERVERS",
                "kafka-cdc-1:9092,kafka-cdc-2:9092,kafka-cdc-3:9092");
        String schemaRegistry = config.get(
                "schema.registry.url",
                "SCHEMA_REGISTRY_URL",
                "http://schema-registry-cdc:8081");
        String sourceTopic = config.get(
                "gl.slim.source.topic",
                "SOURCE_TOPIC",
                "c1.IBASCOA2.G_GENERAL_LEDGER");
        String targetTopic = config.get(
                "gl.slim.output.topic",
                "TARGET_TOPIC",
                "c1.IBASCOA2.G_GENERAL_LEDGER.FLINK");
        String groupId = config.get(
                "gl.slim.group.id",
                "GROUP_ID",
                "flink-general-ledger-slim");

        KafkaTopicAdmin.ensureTopic(
                bootstrapServers,
                targetTopic,
                config.getOptionalPositiveInt("gl.slim.output.topic.partitions", "TARGET_TOPIC_PARTITIONS"),
                config.getShort("gl.slim.output.topic.replication.factor", "TARGET_TOPIC_REPLICATION_FACTOR", (short) 3),
                config.getDurationMillis("output.topic.admin.timeout.ms", "OUTPUT_TOPIC_ADMIN_TIMEOUT_MS", 30_000L));

        StreamExecutionEnvironment env =
        StreamExecutionEnvironment.getExecutionEnvironment();

        String checkpointDir = config.get(
                "checkpoint.dir",
                "CHECKPOINT_DIR",
                "file:///opt/flink/checkpoints");

        env.enableCheckpointing(config.getLong("checkpoint.interval.ms", "CHECKPOINT_INTERVAL_MS", 30_000L));

        // THIS IS THE IMPORTANT FIX
        env.getCheckpointConfig()
                .setCheckpointStorage(checkpointDir);

        env.getCheckpointConfig()
                .setMaxConcurrentCheckpoints(1);

        env.getCheckpointConfig()
                .setMinPauseBetweenCheckpoints(config.getLong(
                        "min.pause.between.checkpoints.ms",
                        "MIN_PAUSE_BETWEEN_CHECKPOINTS_MS",
                        10_000L));

        env.setParallelism(config.getInt("parallelism", "PARALLELISM", 4));

        KafkaSource<GlChange> source = KafkaSource.<GlChange>builder()
                .setBootstrapServers(bootstrapServers)
                .setTopics(sourceTopic)
                .setGroupId(groupId)
                .setStartingOffsets(OffsetsInitializer.earliest())
                .setDeserializer(new DebeziumGeneralLedgerDeserializer(schemaRegistry))
                .build();

        DataStream<GlChange> changed = env
                .fromSource(source, WatermarkStrategy.noWatermarks(), "G_GENERAL_LEDGER CDC")
                .keyBy(GlChange::generalLedgerId)
                .process(new RelevantChangeFilter())
                .name("Suppress irrelevant GL updates");

        KafkaSink<GlChange> sink = KafkaSink.<GlChange>builder()
                .setBootstrapServers(bootstrapServers)
                .setDeliveryGuarantee(DeliveryGuarantee.AT_LEAST_ONCE)
                .setRecordSerializer(new SlimKafkaSerializer(targetTopic, schemaRegistry))
                .build();

        changed.sinkTo(sink).name("G_GENERAL_LEDGER.FLINK");
        env.execute("General Ledger Slim CDC");
    }

    public record GlChange(long generalLedgerId, Long fiscalYearId, Long codingBlockId, boolean deleted) implements Serializable {}
    public record GlState(Long fiscalYearId, Long codingBlockId) implements Serializable {}

    public static class RelevantChangeFilter extends KeyedProcessFunction<Long, GlChange, GlChange> {
        private transient ValueState<GlState> previous;

        @Override
        public void open(org.apache.flink.configuration.Configuration parameters) {
            previous = getRuntimeContext().getState(
                    new ValueStateDescriptor<>("gl-relevant-state", TypeInformation.of(GlState.class)));
        }

        @Override
        public void processElement(GlChange current, Context ctx, Collector<GlChange> out) throws Exception {
            GlState old = previous.value();

            if (current.deleted()) {
                if (old != null) {
                    out.collect(current);
                    previous.clear();
                }
                return;
            }

            if (old == null ||
                    !Objects.equals(old.fiscalYearId(), current.fiscalYearId()) ||
                    !Objects.equals(old.codingBlockId(), current.codingBlockId())) {
                out.collect(current);
                previous.update(new GlState(current.fiscalYearId(), current.codingBlockId()));
            }
        }
    }

    public static class DebeziumGeneralLedgerDeserializer implements KafkaRecordDeserializationSchema<GlChange> {
        private final String registryUrl;
        private transient KafkaAvroDeserializer valueDeserializer;

        public DebeziumGeneralLedgerDeserializer(String registryUrl) {
            this.registryUrl = registryUrl;
        }

        @Override
        public void open(org.apache.flink.api.common.serialization.DeserializationSchema.InitializationContext context) {
            Map<String, Object> config = new HashMap<>();
            config.put("schema.registry.url", registryUrl);
            config.put("specific.avro.reader", false);
            valueDeserializer = new KafkaAvroDeserializer();
            valueDeserializer.configure(config, false);
        }

        @Override
        public void deserialize(ConsumerRecord<byte[], byte[]> record, Collector<GlChange> out) {
            if (record.value() == null) return;

            Object decoded = valueDeserializer.deserialize(record.topic(), record.value());
            if (!(decoded instanceof GenericRecord envelope)) return;

            String op = envelope.get("op") == null ? null : envelope.get("op").toString();
            boolean deleted = "d".equals(op);
            GenericRecord row = asRecord(envelope.get(deleted ? "before" : "after"));
            if (row == null) return;

            Long glId = asLong(row.get("GENERAL_LEDGER_ID"));
            if (glId == null) return;

            out.collect(new GlChange(
                    glId,
                    asLong(row.get("FISCAL_YEAR_ID")),
                    asLong(row.get("CODING_BLOCK_ID")),
                    deleted));
        }

        private static GenericRecord asRecord(Object value) {
            return value instanceof GenericRecord ? (GenericRecord) value : null;
        }

        private static Long asLong(Object value) {
            if (value == null) return null;
            if (value instanceof Number n) return n.longValue();
            return Long.valueOf(value.toString());
        }

        @Override
        public TypeInformation<GlChange> getProducedType() {
            return TypeInformation.of(GlChange.class);
        }
    }

    public static class SlimKafkaSerializer implements KafkaRecordSerializationSchema<GlChange> {
        private final String topic;
        private final String schemaRegistryUrl;
        private transient KafkaAvroSerializer keySerializer;
        private transient KafkaAvroSerializer valueSerializer;
        private transient Schema keySchema;
        private transient Schema valueSchema;

        public SlimKafkaSerializer(String topic, String schemaRegistryUrl) {
            this.topic = topic;
            this.schemaRegistryUrl = schemaRegistryUrl;
        }

        @Override
        public void open(SerializationSchema.InitializationContext context, KafkaSinkContext sinkContext) {
            Map<String, Object> config = new HashMap<>();
            config.put("schema.registry.url", schemaRegistryUrl);
            keySerializer = new KafkaAvroSerializer();
            valueSerializer = new KafkaAvroSerializer();
            keySerializer.configure(config, true);
            valueSerializer.configure(config, false);
            keySchema = new Schema.Parser().parse(OUTPUT_KEY_SCHEMA);
            valueSchema = new Schema.Parser().parse(OUTPUT_VALUE_SCHEMA);
        }

        @Override
        public ProducerRecord<byte[], byte[]> serialize(GlChange row, KafkaSinkContext context, Long timestamp) {
            GenericRecord key = new GenericData.Record(keySchema);
            key.put("GENERAL_LEDGER_ID", row.generalLedgerId());
            byte[] serializedKey = keySerializer.serialize(topic, key);

            if (row.deleted()) {
                return new ProducerRecord<>(topic, serializedKey, null);
            }

            GenericRecord value = new GenericData.Record(valueSchema);
            value.put("GENERAL_LEDGER_ID", row.generalLedgerId());
            value.put("FISCAL_YEAR_ID", row.fiscalYearId());
            value.put("CODING_BLOCK_ID", row.codingBlockId());
            byte[] serializedValue = valueSerializer.serialize(topic, value);
            return new ProducerRecord<>(topic, serializedKey, serializedValue);
        }
    }
}

package bd.gov.finance.cdc;

import io.confluent.kafka.serializers.KafkaAvroDeserializer;
import io.confluent.kafka.serializers.KafkaAvroSerializer;
import org.apache.avro.Schema;
import org.apache.avro.generic.GenericData;
import org.apache.avro.generic.GenericRecord;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.serialization.SerializationSchema;
import org.apache.flink.api.common.state.MapState;
import org.apache.flink.api.common.state.MapStateDescriptor;
import org.apache.flink.api.common.state.ValueState;
import org.apache.flink.api.common.state.ValueStateDescriptor;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.connector.base.DeliveryGuarantee;
import org.apache.flink.connector.kafka.sink.KafkaRecordSerializationSchema;
import org.apache.flink.connector.kafka.sink.KafkaRecordSerializationSchema.KafkaSinkContext;
import org.apache.flink.connector.kafka.sink.KafkaSink;
import org.apache.flink.connector.kafka.source.KafkaSource;
import org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializer;
import org.apache.flink.connector.kafka.source.reader.deserializer.KafkaRecordDeserializationSchema;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.KeyedProcessFunction;
import org.apache.flink.util.Collector;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;

import java.io.Serializable;
import java.util.HashMap;
import java.util.Map;
import java.util.Objects;
import java.util.Properties;

public class GlCodingBlockDimJoinJob {
    private static final String OUTPUT_KEY_SCHEMA = """
        {
          "type":"record",
          "name":"MvGlCodingBlockDimKey",
          "namespace":"c1.IBASCOA2",
          "fields":[
            {"name":"GENERAL_LEDGER_ID","type":"long"}
          ]
        }
        """;

    private static final String OUTPUT_VALUE_SCHEMA = """
        {
          "type":"record",
          "name":"MvGlCodingBlockDim",
          "namespace":"c1.IBASCOA2",
          "fields":[
            {"name":"GENERAL_LEDGER_ID","type":"long"},
            {"name":"FISCAL_YEAR_ID","type":["null","long"],"default":null},
            {"name":"CODING_BLOCK_ID","type":["null","long"],"default":null},
            {"name":"CODING_BLOCK_CODE","type":["null","string"],"default":null},
            {"name":"SEG1_ELEMENT_DATA_ID","type":["null","long"],"default":null},
            {"name":"SEG2_ELEMENT_DATA_ID","type":["null","long"],"default":null},
            {"name":"SEG3_ELEMENT_DATA_ID","type":["null","long"],"default":null},
            {"name":"SEG4_ELEMENT_DATA_ID","type":["null","long"],"default":null},
            {"name":"SEG5_ELEMENT_DATA_ID","type":["null","long"],"default":null},
            {"name":"ORG_ID","type":["null","long"],"default":null},
            {"name":"ORG_CODE","type":["null","string"],"default":null},
            {"name":"OPR_ID","type":["null","long"],"default":null},
            {"name":"OPR_CODE","type":["null","string"],"default":null},
            {"name":"FUND_ID","type":["null","long"],"default":null},
            {"name":"FUND_CODE","type":["null","string"],"default":null},
            {"name":"ECONOMIC_ID","type":["null","long"],"default":null},
            {"name":"ECONOMIC_CODE","type":["null","string"],"default":null},
            {"name":"MOP_ID","type":["null","long"],"default":null},
            {"name":"MOP_CODE","type":["null","string"],"default":null},
            {"name":"ECONOMIC_L1_CODE","type":["null","string"],"default":null},
            {"name":"IS_PUBLIC_ACCOUNT_ECONOMIC","type":[{"type":"long","connect.default":0},"null"],"default":0}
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
        String glSlimTopic = config.get(
                "join.gl.slim.topic",
                "GL_SLIM_TOPIC",
                "c1.IBASCOA2.G_GENERAL_LEDGER.FLINK");
        String codingBlockDimTopic = config.get(
                "join.coding.block.dim.topic",
                "CODING_BLOCK_DIM_TOPIC",
                "c1.IBASCOA2.MV_CODING_BLOCK_DM");
        String targetTopic = config.get(
                "join.output.topic",
                "JOIN_TARGET_TOPIC",
                "c1.IBASCOA2.MV_GL_CODING_BLOCK_DM");
        String groupId = config.get(
                "join.group.id",
                "JOIN_GROUP_ID",
                "flink-mv-gl-coding-block-dm");

        KafkaTopicAdmin.ensureTopic(
                bootstrapServers,
                targetTopic,
                config.getOptionalPositiveInt("join.output.topic.partitions", "JOIN_TARGET_TOPIC_PARTITIONS"),
                config.getShort("join.output.topic.replication.factor", "JOIN_TARGET_TOPIC_REPLICATION_FACTOR", (short) 3),
                config.getDurationMillis("output.topic.admin.timeout.ms", "OUTPUT_TOPIC_ADMIN_TIMEOUT_MS", 30_000L));

        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.enableCheckpointing(config.getLong("checkpoint.interval.ms", "CHECKPOINT_INTERVAL_MS", 30_000L));
        env.getCheckpointConfig().setCheckpointStorage(config.get(
                "checkpoint.dir",
                "CHECKPOINT_DIR",
                "file:///opt/flink/checkpoints"));
        env.getCheckpointConfig().setMaxConcurrentCheckpoints(1);
        env.getCheckpointConfig().setMinPauseBetweenCheckpoints(config.getLong(
                "min.pause.between.checkpoints.ms",
                "MIN_PAUSE_BETWEEN_CHECKPOINTS_MS",
                10_000L));
        env.setParallelism(config.getInt("parallelism", "PARALLELISM", 4));

        KafkaSource<GlSlimEvent> glSource = KafkaSource.<GlSlimEvent>builder()
                .setBootstrapServers(bootstrapServers)
                .setTopics(glSlimTopic)
                .setGroupId(groupId + "-gl")
                .setStartingOffsets(OffsetsInitializer.earliest())
                .setDeserializer(new GlSlimDeserializer(schemaRegistry))
                .build();

        KafkaSource<CodingBlockDimEvent> dimSource = KafkaSource.<CodingBlockDimEvent>builder()
                .setBootstrapServers(bootstrapServers)
                .setTopics(codingBlockDimTopic)
                .setGroupId(groupId + "-dim")
                .setStartingOffsets(OffsetsInitializer.earliest())
                .setDeserializer(new CodingBlockDimDeserializer(schemaRegistry))
                .build();

        DataStream<JoinCommand> glCommands = env
                .fromSource(glSource, WatermarkStrategy.noWatermarks(), "G_GENERAL_LEDGER.FLINK")
                .keyBy(GlSlimEvent::generalLedgerId)
                .process(new GlIndexFunction())
                .name("Track GL coding block moves");

        DataStream<JoinCommand> dimCommands = env
                .fromSource(dimSource, WatermarkStrategy.noWatermarks(), "MV_CODING_BLOCK_DM")
                .map(JoinCommand::fromDim)
                .name("Coding block dimension updates");

        DataStream<JoinedGlCodingBlock> joined = glCommands
                .union(dimCommands)
                .keyBy(JoinCommand::codingBlockId)
                .process(new JoinByCodingBlockFunction())
                .name("Join GL slim with coding block dimension");

        Properties producerProps = new Properties();
        producerProps.setProperty(
                ProducerConfig.COMPRESSION_TYPE_CONFIG,
                config.get("sink.compression.type", "SINK_COMPRESSION_TYPE", "lz4"));

        KafkaSink<JoinedGlCodingBlock> sink = KafkaSink.<JoinedGlCodingBlock>builder()
                .setBootstrapServers(bootstrapServers)
                .setKafkaProducerConfig(producerProps)
                .setDeliveryGuarantee(DeliveryGuarantee.AT_LEAST_ONCE)
                .setRecordSerializer(new JoinedSerializer(targetTopic, schemaRegistry))
                .build();

        joined.sinkTo(sink).name("MV_GL_CODING_BLOCK_DM");
        env.execute("GL Coding Block Dimension Join");
    }

    public record GlSlimEvent(
            long generalLedgerId,
            Long fiscalYearId,
            Long codingBlockId,
            boolean deleted) implements Serializable {
    }

    public record CodingBlockDim(
            long codingBlockId,
            String codingBlockCode,
            Long seg1ElementDataId,
            Long seg2ElementDataId,
            Long seg3ElementDataId,
            Long seg4ElementDataId,
            Long seg5ElementDataId,
            Long orgId,
            String orgCode,
            Long oprId,
            String oprCode,
            Long fundId,
            String fundCode,
            Long economicId,
            String economicCode,
            Long mopId,
            String mopCode,
            String economicL1Code,
            Long isPublicAccountEconomic) implements Serializable {
    }

    public record CodingBlockDimEvent(CodingBlockDim dim, boolean deleted) implements Serializable {
    }

    public record GlRef(long generalLedgerId, Long fiscalYearId, Long codingBlockId) implements Serializable {
    }

    public record JoinCommand(
            CommandType type,
            Long codingBlockId,
            Long generalLedgerId,
            Long fiscalYearId,
            CodingBlockDim dim) implements Serializable {

        public static JoinCommand upsertGl(GlRef ref) {
            return new JoinCommand(
                    CommandType.UPSERT_GL,
                    ref.codingBlockId(),
                    ref.generalLedgerId(),
                    ref.fiscalYearId(),
                    null);
        }

        public static JoinCommand removeGl(GlRef ref, boolean tombstoneOutput) {
            return new JoinCommand(
                    tombstoneOutput ? CommandType.DELETE_GL_OUTPUT : CommandType.REMOVE_GL_INDEX,
                    ref.codingBlockId(),
                    ref.generalLedgerId(),
                    ref.fiscalYearId(),
                    null);
        }

        public static JoinCommand fromDim(CodingBlockDimEvent event) {
            return new JoinCommand(
                    event.deleted() ? CommandType.DELETE_DIM : CommandType.UPSERT_DIM,
                    event.dim().codingBlockId(),
                    null,
                    null,
                    event.dim());
        }
    }

    public enum CommandType {
        UPSERT_GL,
        REMOVE_GL_INDEX,
        DELETE_GL_OUTPUT,
        UPSERT_DIM,
        DELETE_DIM
    }

    public record JoinedGlCodingBlock(
            long generalLedgerId,
            Long fiscalYearId,
            Long codingBlockId,
            CodingBlockDim dim,
            boolean deleted) implements Serializable {

        public static JoinedGlCodingBlock tombstone(long generalLedgerId) {
            return new JoinedGlCodingBlock(generalLedgerId, null, null, null, true);
        }

        public static JoinedGlCodingBlock joined(GlRef ref, CodingBlockDim dim) {
            return new JoinedGlCodingBlock(
                    ref.generalLedgerId(),
                    ref.fiscalYearId(),
                    ref.codingBlockId(),
                    dim,
                    false);
        }
    }

    public static class GlIndexFunction extends KeyedProcessFunction<Long, GlSlimEvent, JoinCommand> {
        private transient ValueState<GlRef> previous;

        @Override
        public void open(org.apache.flink.configuration.Configuration parameters) {
            previous = getRuntimeContext().getState(
                    new ValueStateDescriptor<>("gl-current-coding-block", TypeInformation.of(GlRef.class)));
        }

        @Override
        public void processElement(GlSlimEvent event, Context ctx, Collector<JoinCommand> out) throws Exception {
            GlRef old = previous.value();

            if (event.deleted() || event.codingBlockId() == null) {
                if (old != null) {
                    out.collect(JoinCommand.removeGl(old, true));
                    previous.clear();
                }
                return;
            }

            GlRef current = new GlRef(event.generalLedgerId(), event.fiscalYearId(), event.codingBlockId());
            if (old != null && !Objects.equals(old.codingBlockId(), current.codingBlockId())) {
                out.collect(JoinCommand.removeGl(old, false));
            }
            previous.update(current);
            out.collect(JoinCommand.upsertGl(current));
        }
    }

    public static class JoinByCodingBlockFunction extends KeyedProcessFunction<Long, JoinCommand, JoinedGlCodingBlock> {
        private transient ValueState<CodingBlockDim> dimState;
        private transient MapState<Long, GlRef> glRefs;

        @Override
        public void open(org.apache.flink.configuration.Configuration parameters) {
            dimState = getRuntimeContext().getState(
                    new ValueStateDescriptor<>("coding-block-dim", TypeInformation.of(CodingBlockDim.class)));
            glRefs = getRuntimeContext().getMapState(
                    new MapStateDescriptor<>(
                            "gl-refs-by-coding-block",
                            TypeInformation.of(Long.class),
                            TypeInformation.of(GlRef.class)));
        }

        @Override
        public void processElement(JoinCommand command, Context ctx, Collector<JoinedGlCodingBlock> out) throws Exception {
            switch (command.type()) {
                case UPSERT_GL -> {
                    GlRef ref = new GlRef(command.generalLedgerId(), command.fiscalYearId(), command.codingBlockId());
                    glRefs.put(ref.generalLedgerId(), ref);
                    CodingBlockDim dim = dimState.value();
                    if (dim != null) {
                        out.collect(JoinedGlCodingBlock.joined(ref, dim));
                    }
                }
                case REMOVE_GL_INDEX -> glRefs.remove(command.generalLedgerId());
                case DELETE_GL_OUTPUT -> {
                    glRefs.remove(command.generalLedgerId());
                    out.collect(JoinedGlCodingBlock.tombstone(command.generalLedgerId()));
                }
                case UPSERT_DIM -> {
                    dimState.update(command.dim());
                    for (GlRef ref : glRefs.values()) {
                        out.collect(JoinedGlCodingBlock.joined(ref, command.dim()));
                    }
                }
                case DELETE_DIM -> {
                    dimState.clear();
                    for (GlRef ref : glRefs.values()) {
                        out.collect(JoinedGlCodingBlock.tombstone(ref.generalLedgerId()));
                    }
                }
            }
        }
    }

    public static class GlSlimDeserializer implements KafkaRecordDeserializationSchema<GlSlimEvent> {
        private final String registryUrl;
        private transient KafkaAvroDeserializer keyDeserializer;
        private transient KafkaAvroDeserializer valueDeserializer;

        public GlSlimDeserializer(String registryUrl) {
            this.registryUrl = registryUrl;
        }

        @Override
        public void open(org.apache.flink.api.common.serialization.DeserializationSchema.InitializationContext context) {
            Map<String, Object> config = avroConfig(registryUrl);
            keyDeserializer = new KafkaAvroDeserializer();
            valueDeserializer = new KafkaAvroDeserializer();
            keyDeserializer.configure(config, true);
            valueDeserializer.configure(config, false);
        }

        @Override
        public void deserialize(ConsumerRecord<byte[], byte[]> record, Collector<GlSlimEvent> out) {
            Long keyGlId = glIdFromKey(record.topic(), record.key(), keyDeserializer);
            if (keyGlId == null) {
                return;
            }
            if (record.value() == null) {
                out.collect(new GlSlimEvent(keyGlId, null, null, true));
                return;
            }

            Object decoded = valueDeserializer.deserialize(record.topic(), record.value());
            if (!(decoded instanceof GenericRecord row)) {
                return;
            }

            Long glId = asLong(row.get("GENERAL_LEDGER_ID"));
            out.collect(new GlSlimEvent(
                    glId == null ? keyGlId : glId,
                    asLong(row.get("FISCAL_YEAR_ID")),
                    asLong(row.get("CODING_BLOCK_ID")),
                    false));
        }

        private static Long glIdFromKey(String topic, byte[] keyBytes, KafkaAvroDeserializer deserializer) {
            if (keyBytes == null) {
                return null;
            }
            Object decoded = deserializer.deserialize(topic, keyBytes);
            if (!(decoded instanceof GenericRecord key)) {
                return null;
            }
            return asLong(key.get("GENERAL_LEDGER_ID"));
        }

        @Override
        public TypeInformation<GlSlimEvent> getProducedType() {
            return TypeInformation.of(GlSlimEvent.class);
        }
    }

    public static class CodingBlockDimDeserializer implements KafkaRecordDeserializationSchema<CodingBlockDimEvent> {
        private final String registryUrl;
        private transient KafkaAvroDeserializer valueDeserializer;

        public CodingBlockDimDeserializer(String registryUrl) {
            this.registryUrl = registryUrl;
        }

        @Override
        public void open(org.apache.flink.api.common.serialization.DeserializationSchema.InitializationContext context) {
            valueDeserializer = new KafkaAvroDeserializer();
            valueDeserializer.configure(avroConfig(registryUrl), false);
        }

        @Override
        public void deserialize(ConsumerRecord<byte[], byte[]> record, Collector<CodingBlockDimEvent> out) {
            if (record.value() == null) {
                return;
            }
            Object decoded = valueDeserializer.deserialize(record.topic(), record.value());
            if (!(decoded instanceof GenericRecord envelope)) {
                return;
            }

            String op = envelope.get("op") == null ? null : envelope.get("op").toString();
            boolean deleted = "d".equals(op);
            GenericRecord row = asRecord(envelope.get(deleted ? "before" : "after"));
            if (row == null) {
                return;
            }

            CodingBlockDim dim = dimFromRow(row);
            if (dim != null) {
                out.collect(new CodingBlockDimEvent(dim, deleted));
            }
        }

        @Override
        public TypeInformation<CodingBlockDimEvent> getProducedType() {
            return TypeInformation.of(CodingBlockDimEvent.class);
        }
    }

    public static class JoinedSerializer implements KafkaRecordSerializationSchema<JoinedGlCodingBlock> {
        private final String topic;
        private final String registryUrl;
        private transient KafkaAvroSerializer keySerializer;
        private transient KafkaAvroSerializer valueSerializer;
        private transient Schema keySchema;
        private transient Schema valueSchema;

        public JoinedSerializer(String topic, String registryUrl) {
            this.topic = topic;
            this.registryUrl = registryUrl;
        }

        @Override
        public void open(SerializationSchema.InitializationContext context, KafkaSinkContext sinkContext) {
            Map<String, Object> config = avroConfig(registryUrl);
            keySerializer = new KafkaAvroSerializer();
            valueSerializer = new KafkaAvroSerializer();
            keySerializer.configure(config, true);
            valueSerializer.configure(config, false);
            keySchema = new Schema.Parser().parse(OUTPUT_KEY_SCHEMA);
            valueSchema = new Schema.Parser().parse(OUTPUT_VALUE_SCHEMA);
        }

        @Override
        public ProducerRecord<byte[], byte[]> serialize(
                JoinedGlCodingBlock row,
                KafkaSinkContext context,
                Long timestamp) {
            GenericRecord key = new GenericData.Record(keySchema);
            key.put("GENERAL_LEDGER_ID", row.generalLedgerId());
            byte[] serializedKey = keySerializer.serialize(topic, key);

            if (row.deleted()) {
                return new ProducerRecord<>(topic, serializedKey, null);
            }

            GenericRecord value = new GenericData.Record(valueSchema);
            CodingBlockDim dim = row.dim();
            value.put("GENERAL_LEDGER_ID", row.generalLedgerId());
            value.put("FISCAL_YEAR_ID", row.fiscalYearId());
            value.put("CODING_BLOCK_ID", row.codingBlockId());
            value.put("CODING_BLOCK_CODE", dim.codingBlockCode());
            value.put("SEG1_ELEMENT_DATA_ID", dim.seg1ElementDataId());
            value.put("SEG2_ELEMENT_DATA_ID", dim.seg2ElementDataId());
            value.put("SEG3_ELEMENT_DATA_ID", dim.seg3ElementDataId());
            value.put("SEG4_ELEMENT_DATA_ID", dim.seg4ElementDataId());
            value.put("SEG5_ELEMENT_DATA_ID", dim.seg5ElementDataId());
            value.put("ORG_ID", dim.orgId());
            value.put("ORG_CODE", dim.orgCode());
            value.put("OPR_ID", dim.oprId());
            value.put("OPR_CODE", dim.oprCode());
            value.put("FUND_ID", dim.fundId());
            value.put("FUND_CODE", dim.fundCode());
            value.put("ECONOMIC_ID", dim.economicId());
            value.put("ECONOMIC_CODE", dim.economicCode());
            value.put("MOP_ID", dim.mopId());
            value.put("MOP_CODE", dim.mopCode());
            value.put("ECONOMIC_L1_CODE", dim.economicL1Code());
            value.put("IS_PUBLIC_ACCOUNT_ECONOMIC", dim.isPublicAccountEconomic());
            return new ProducerRecord<>(topic, serializedKey, valueSerializer.serialize(topic, value));
        }
    }

    private static Map<String, Object> avroConfig(String registryUrl) {
        Map<String, Object> config = new HashMap<>();
        config.put("schema.registry.url", registryUrl);
        config.put("specific.avro.reader", false);
        return config;
    }

    private static CodingBlockDim dimFromRow(GenericRecord row) {
        Long codingBlockId = asLong(row.get("CODING_BLOCK_ID"));
        if (codingBlockId == null) {
            return null;
        }
        return new CodingBlockDim(
                codingBlockId,
                asString(row.get("CODING_BLOCK_CODE")),
                asLong(row.get("SEG1_ELEMENT_DATA_ID")),
                asLong(row.get("SEG2_ELEMENT_DATA_ID")),
                asLong(row.get("SEG3_ELEMENT_DATA_ID")),
                asLong(row.get("SEG4_ELEMENT_DATA_ID")),
                asLong(row.get("SEG5_ELEMENT_DATA_ID")),
                asLong(row.get("ORG_ID")),
                asString(row.get("ORG_CODE")),
                asLong(row.get("OPR_ID")),
                asString(row.get("OPR_CODE")),
                asLong(row.get("FUND_ID")),
                asString(row.get("FUND_CODE")),
                asLong(row.get("ECONOMIC_ID")),
                asString(row.get("ECONOMIC_CODE")),
                asLong(row.get("MOP_ID")),
                asString(row.get("MOP_CODE")),
                asString(row.get("ECONOMIC_L1_CODE")),
                defaultLong(fieldValue(row, "IS_PUBLIC_ACCOUNT_ECONOMIC"), 0L));
    }

    private static Object fieldValue(GenericRecord row, String fieldName) {
        return row.getSchema().getField(fieldName) == null ? null : row.get(fieldName);
    }

    private static GenericRecord asRecord(Object value) {
        return value instanceof GenericRecord record ? record : null;
    }

    private static Long asLong(Object value) {
        if (value == null) {
            return null;
        }
        if (value instanceof Number number) {
            return number.longValue();
        }
        return Long.valueOf(value.toString());
    }

    private static Long defaultLong(Object value, long fallback) {
        Long parsed = asLong(value);
        return parsed == null ? fallback : parsed;
    }

    private static String asString(Object value) {
        return value == null ? null : value.toString();
    }
}

package bd.gov.ibas.cdc.reconcile;

import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.connector.base.DeliveryGuarantee;
import org.apache.flink.connector.kafka.sink.KafkaSink;
import org.apache.flink.connector.kafka.source.KafkaSource;
import org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializer;
import org.apache.flink.contrib.streaming.state.EmbeddedRocksDBStateBackend;
import org.apache.flink.streaming.api.CheckpointingMode;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.datastream.SingleOutputStreamOperator;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.kafka.clients.consumer.OffsetResetStrategy;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public final class ReconcileJob {
    private static final Logger LOG = LoggerFactory.getLogger(ReconcileJob.class);

    private ReconcileJob() {
    }

    public static void main(String[] args) throws Exception {
        AppConfig config = AppConfig.load(args);
        OutputTopicAdmin.ensure(config);

        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.setParallelism(config.parallelism());
        env.enableCheckpointing(config.checkpointInterval().toMillis(), CheckpointingMode.AT_LEAST_ONCE);
        env.getCheckpointConfig().setCheckpointTimeout(config.checkpointTimeout().toMillis());
        env.getCheckpointConfig().setMinPauseBetweenCheckpoints(config.minPauseBetweenCheckpoints().toMillis());

        if (config.rocksDbEnabled()) {
            env.setStateBackend(new EmbeddedRocksDBStateBackend(true));
        }
        if (!config.checkpointStorage().isBlank()) {
            env.getCheckpointConfig().setCheckpointStorage(config.checkpointStorage());
        }

        KafkaSource<ReconcileEvent> source = KafkaSource.<ReconcileEvent>builder()
                .setBootstrapServers(config.kafkaBootstrapServers())
                .setGroupId(config.groupId())
                .setTopics(config.cdcTopic(), config.backfillTopic())
                .setStartingOffsets(offsetsInitializer(config.startingOffsets()))
                .setDeserializer(new RawKafkaRecordDeserializer(
                        config.cdcTopic(),
                        config.backfillTopic(),
                        config.schemaRegistryUrl(),
                        config.backfillDefaultScn()))
                .build();

        DataStream<ReconcileEvent> input = env.fromSource(
                source,
                WatermarkStrategy.noWatermarks(),
                "cdc-temp-and-backfill");

        SingleOutputStreamOperator<ReconcileEvent> reconciled = input
                .keyBy(ReconcileEvent::getKeyStateId)
                .process(new ReconciliationFunction(config.stateTtlHours()))
                .name("suppress-stale-backfill")
                .uid("suppress-stale-backfill");

        KafkaSink<ReconcileEvent> sink = kafkaSink(config);
        reconciled
                .sinkTo(sink)
                .name("raw-byte-output")
                .uid("raw-byte-output");

        LOG.info(
                "Starting reconciliation: cdcTopic={}, backfillTopic={}, outputTopic={}, groupId={}, offsets={}",
                config.cdcTopic(),
                config.backfillTopic(),
                config.outputTopic(),
                config.groupId(),
                config.startingOffsets());

        env.execute("CDC Topic Reconciler");
    }

    private static KafkaSink<ReconcileEvent> kafkaSink(AppConfig config) {
        var builder = KafkaSink.<ReconcileEvent>builder()
                .setBootstrapServers(config.kafkaBootstrapServers())
                .setKafkaProducerConfig(config.sinkProducerProperties())
                .setRecordSerializer(new PassthroughKafkaSerializer(config.outputTopic(), config.outputPartition()))
                .setDeliverGuarantee(config.sinkDeliveryGuarantee());

        if (config.sinkDeliveryGuarantee() == DeliveryGuarantee.EXACTLY_ONCE) {
            builder.setTransactionalIdPrefix(config.sinkTransactionalIdPrefix());
        }
        return builder.build();
    }

    private static OffsetsInitializer offsetsInitializer(String value) {
        return switch (value) {
            case "latest" -> OffsetsInitializer.latest();
            case "committed", "committed-earliest" ->
                    OffsetsInitializer.committedOffsets(OffsetResetStrategy.EARLIEST);
            case "committed-latest" ->
                    OffsetsInitializer.committedOffsets(OffsetResetStrategy.LATEST);
            case "earliest" -> OffsetsInitializer.earliest();
            default -> throw new IllegalArgumentException("Unsupported starting.offsets: " + value);
        };
    }
}

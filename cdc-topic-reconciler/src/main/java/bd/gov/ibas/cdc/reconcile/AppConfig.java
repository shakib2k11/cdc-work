package bd.gov.ibas.cdc.reconcile;

import org.apache.flink.connector.base.DeliveryGuarantee;
import org.apache.kafka.clients.producer.ProducerConfig;

import java.io.IOException;
import java.io.InputStream;
import java.io.Serializable;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.Locale;
import java.util.Properties;

public class AppConfig implements Serializable {
    private final Properties properties;

    private AppConfig(Properties properties) {
        this.properties = properties;
    }

    public static AppConfig load(String[] args) throws IOException {
        Properties props = new Properties();

        try (InputStream in = AppConfig.class.getClassLoader().getResourceAsStream("application.properties")) {
            if (in != null) {
                props.load(in);
            }
        }

        Properties cliOverrides = new Properties();
        String configPath = null;
        for (int i = 0; i < args.length; i++) {
            String arg = args[i];
            if ("--config".equals(arg)) {
                configPath = requireValue(args, ++i, "--config");
                continue;
            }
            if (arg.startsWith("--config=")) {
                configPath = arg.substring("--config=".length());
                continue;
            }
            if (arg.startsWith("--")) {
                String keyValue = arg.substring(2);
                int equalsAt = keyValue.indexOf('=');
                if (equalsAt >= 0) {
                    cliOverrides.setProperty(keyValue.substring(0, equalsAt), keyValue.substring(equalsAt + 1));
                } else {
                    cliOverrides.setProperty(keyValue, requireValue(args, ++i, arg));
                }
            }
        }

        if (configPath != null && !configPath.isBlank()) {
            try (InputStream in = Files.newInputStream(Path.of(configPath))) {
                props.load(in);
            }
        }

        props.putAll(cliOverrides);
        return new AppConfig(props);
    }

    private static String requireValue(String[] args, int index, String option) {
        if (index >= args.length) {
            throw new IllegalArgumentException("Missing value for " + option);
        }
        return args[index];
    }

    public String kafkaBootstrapServers() {
        return required("kafka.bootstrap.servers");
    }

    public String schemaRegistryUrl() {
        return required("schema.registry.url");
    }

    public String cdcTopic() {
        return required("cdc.topic");
    }

    public String backfillTopic() {
        return required("backfill.topic");
    }

    public String outputTopic() {
        return required("output.topic");
    }

    public Integer outputPartition() {
        String value = get("output.partition", "");
        if (value.isBlank() || "null".equalsIgnoreCase(value)) {
            return null;
        }
        return Integer.parseInt(value);
    }

    public Integer outputTopicPartitions() {
        String value = get("output.topic.partitions", "");
        if (value.isBlank() || "null".equalsIgnoreCase(value)) {
            return null;
        }
        int partitions = Integer.parseInt(value);
        if (partitions <= 0) {
            throw new IllegalArgumentException("output.topic.partitions must be greater than zero");
        }
        return partitions;
    }

    public short outputTopicReplicationFactor() {
        short replicationFactor = getShort("output.topic.replication.factor", (short) 3);
        if (replicationFactor <= 0) {
            throw new IllegalArgumentException("output.topic.replication.factor must be greater than zero");
        }
        return replicationFactor;
    }

    public Duration outputTopicAdminTimeout() {
        return Duration.ofMillis(getLong("output.topic.admin.timeout.ms", 30_000L));
    }

    public String groupId() {
        return required("group.id");
    }

    public String startingOffsets() {
        return get("starting.offsets", "earliest").toLowerCase(Locale.ROOT);
    }

    public int parallelism() {
        return getInt("parallelism", 64);
    }

    public Duration checkpointInterval() {
        return Duration.ofMillis(getLong("checkpoint.interval.ms", 60_000L));
    }

    public Duration checkpointTimeout() {
        return Duration.ofMillis(getLong("checkpoint.timeout.ms", 600_000L));
    }

    public Duration minPauseBetweenCheckpoints() {
        return Duration.ofMillis(getLong("min.pause.between.checkpoints.ms", 30_000L));
    }

    public long stateTtlHours() {
        return getLong("state.ttl.hours", 0L);
    }

    public boolean rocksDbEnabled() {
        return getBoolean("rocksdb.enabled", true);
    }

    public String checkpointStorage() {
        return get("checkpoint.storage", "");
    }

    public Long backfillDefaultScn() {
        String value = get("backfill.default.scn", "");
        if (value.isBlank() || "null".equalsIgnoreCase(value)) {
            return null;
        }
        return Long.parseLong(value);
    }

    public DeliveryGuarantee sinkDeliveryGuarantee() {
        String value = get("sink.delivery.guarantee", "at_least_once")
                .toUpperCase(Locale.ROOT)
                .replace('-', '_');
        return DeliveryGuarantee.valueOf(value);
    }

    public String sinkTransactionalIdPrefix() {
        return get("sink.transactional.id.prefix", "cdc-topic-reconciler");
    }

    public Properties sinkProducerProperties() {
        Properties producerProperties = new Properties();
        producerProperties.setProperty(
                ProducerConfig.COMPRESSION_TYPE_CONFIG,
                get("sink.compression.type", "lz4"));
        putIfConfigured(producerProperties, ProducerConfig.LINGER_MS_CONFIG, "sink.linger.ms");
        putIfConfigured(producerProperties, ProducerConfig.BATCH_SIZE_CONFIG, "sink.batch.size");
        putIfConfigured(producerProperties, ProducerConfig.ACKS_CONFIG, "sink.acks");
        return producerProperties;
    }

    private String required(String key) {
        String value = properties.getProperty(key);
        if (value == null || value.isBlank()) {
            throw new IllegalArgumentException("Missing required config: " + key);
        }
        return value.trim();
    }

    private String get(String key, String fallback) {
        String value = properties.getProperty(key);
        return value == null ? fallback : value.trim();
    }

    private int getInt(String key, int fallback) {
        String value = properties.getProperty(key);
        return value == null || value.isBlank() ? fallback : Integer.parseInt(value.trim());
    }

    private long getLong(String key, long fallback) {
        String value = properties.getProperty(key);
        return value == null || value.isBlank() ? fallback : Long.parseLong(value.trim());
    }

    private short getShort(String key, short fallback) {
        String value = properties.getProperty(key);
        return value == null || value.isBlank() ? fallback : Short.parseShort(value.trim());
    }

    private boolean getBoolean(String key, boolean fallback) {
        String value = properties.getProperty(key);
        return value == null || value.isBlank() ? fallback : Boolean.parseBoolean(value.trim());
    }

    private void putIfConfigured(Properties target, String producerKey, String configKey) {
        String value = properties.getProperty(configKey);
        if (value != null && !value.isBlank()) {
            target.setProperty(producerKey, value.trim());
        }
    }
}

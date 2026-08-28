package bd.gov.ibas.cdc.reconcile;

import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.admin.TopicDescription;
import org.apache.kafka.common.errors.TopicExistsException;
import org.apache.kafka.common.errors.UnknownTopicOrPartitionException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;

public final class OutputTopicAdmin {
    private static final Logger LOG = LoggerFactory.getLogger(OutputTopicAdmin.class);

    private OutputTopicAdmin() {
    }

    public static void ensure(AppConfig config) throws Exception {
        Integer expectedPartitions = config.outputTopicPartitions();
        Integer forcedPartition = config.outputPartition();
        if (expectedPartitions == null && forcedPartition == null) {
            return;
        }

        Properties adminProperties = new Properties();
        adminProperties.setProperty(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, config.kafkaBootstrapServers());

        try (AdminClient admin = AdminClient.create(adminProperties)) {
            TopicDescription topicDescription = describe(admin, config.outputTopic(), config.outputTopicAdminTimeout());
            if (topicDescription == null) {
                if (expectedPartitions == null) {
                    throw new IllegalStateException(
                            "Output topic does not exist and output.topic.partitions is not configured: "
                                    + config.outputTopic());
                }
                create(admin, config, expectedPartitions);
                topicDescription = describe(admin, config.outputTopic(), config.outputTopicAdminTimeout());
            }

            int actualPartitions = topicDescription.partitions().size();
            if (expectedPartitions != null && actualPartitions != expectedPartitions) {
                throw new IllegalStateException(
                        "Output topic " + config.outputTopic()
                                + " has " + actualPartitions + " partitions, but output.topic.partitions="
                                + expectedPartitions
                                + ". Refusing to continue because changing partitions after keyed data exists can change key routing.");
            }
            if (forcedPartition != null && (forcedPartition < 0 || forcedPartition >= actualPartitions)) {
                throw new IllegalStateException(
                        "output.partition=" + forcedPartition
                                + " is invalid for output topic " + config.outputTopic()
                                + " with " + actualPartitions + " partitions");
            }

            LOG.info(
                    "Output topic ready: topic={}, partitions={}, forcedPartition={}",
                    config.outputTopic(),
                    actualPartitions,
                    forcedPartition == null ? "<key-partitioner>" : forcedPartition);
        }
    }

    private static TopicDescription describe(AdminClient admin, String topic, Duration timeout) throws Exception {
        try {
            Map<String, TopicDescription> descriptions = admin.describeTopics(List.of(topic))
                    .all()
                    .get(timeout.toMillis(), TimeUnit.MILLISECONDS);
            return descriptions.get(topic);
        } catch (ExecutionException e) {
            if (e.getCause() instanceof UnknownTopicOrPartitionException) {
                return null;
            }
            throw e;
        }
    }

    private static void create(AdminClient admin, AppConfig config, int partitions) throws Exception {
        NewTopic topic = new NewTopic(
                config.outputTopic(),
                partitions,
                config.outputTopicReplicationFactor());
        try {
            admin.createTopics(List.of(topic))
                    .all()
                    .get(config.outputTopicAdminTimeout().toMillis(), TimeUnit.MILLISECONDS);
            LOG.info(
                    "Created output topic: topic={}, partitions={}, replicationFactor={}",
                    config.outputTopic(),
                    partitions,
                    config.outputTopicReplicationFactor());
        } catch (ExecutionException e) {
            if (!(e.getCause() instanceof TopicExistsException)) {
                throw e;
            }
            LOG.info("Output topic already exists after create attempt: topic={}", config.outputTopic());
        }
    }
}

package bd.gov.finance.cdc;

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

public final class KafkaTopicAdmin {
    private static final Logger LOG = LoggerFactory.getLogger(KafkaTopicAdmin.class);

    private KafkaTopicAdmin() {
    }

    public static void ensureTopic(
            String bootstrapServers,
            String topic,
            Integer expectedPartitions,
            short replicationFactor,
            Duration timeout) throws Exception {
        if (expectedPartitions == null) {
            return;
        }

        Properties adminProps = new Properties();
        adminProps.setProperty(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);

        try (AdminClient admin = AdminClient.create(adminProps)) {
            TopicDescription description = describe(admin, topic, timeout);
            if (description == null) {
                create(admin, topic, expectedPartitions, replicationFactor, timeout);
                description = waitForDescription(admin, topic, timeout);
            }

            if (description == null) {
                throw new IllegalStateException(
                        "Topic " + topic + " could not be described within " + timeout.toMillis()
                                + " ms after create/check. Verify Kafka admin ACLs, broker connectivity, "
                                + "and that replication factor " + replicationFactor + " is valid for the cluster.");
            }

            int actualPartitions = description.partitions().size();
            if (actualPartitions != expectedPartitions) {
                throw new IllegalStateException(
                        "Topic " + topic + " has " + actualPartitions
                                + " partitions, but expected " + expectedPartitions);
            }
            LOG.info("Topic ready: topic={}, partitions={}", topic, actualPartitions);
        }
    }

    private static TopicDescription waitForDescription(AdminClient admin, String topic, Duration timeout) throws Exception {
        long deadline = System.nanoTime() + timeout.toNanos();
        while (true) {
            long remainingNanos = deadline - System.nanoTime();
            if (remainingNanos <= 0) {
                return null;
            }

            Duration attemptTimeout = Duration.ofMillis(
                    Math.max(1L, Math.min(TimeUnit.NANOSECONDS.toMillis(remainingNanos), 5_000L)));
            TopicDescription description = describe(admin, topic, attemptTimeout);
            if (description != null) {
                return description;
            }

            LOG.info("Waiting for Kafka topic metadata: topic={}", topic);
            Thread.sleep(Math.min(1_000L, attemptTimeout.toMillis()));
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

    private static void create(
            AdminClient admin,
            String topic,
            int partitions,
            short replicationFactor,
            Duration timeout) throws Exception {
        try {
            NewTopic newTopic = new NewTopic(topic, partitions, replicationFactor)
                    .configs(Map.of(
                            "cleanup.policy", "compact",
                            "compression.type", "producer"));
            admin.createTopics(List.of(newTopic))
                    .all()
                    .get(timeout.toMillis(), TimeUnit.MILLISECONDS);
            LOG.info(
                    "Created topic: topic={}, partitions={}, replicationFactor={}",
                    topic,
                    partitions,
                    replicationFactor);
        } catch (ExecutionException e) {
            if (!(e.getCause() instanceof TopicExistsException)) {
                throw e;
            }
            LOG.info("Topic already exists after create attempt: topic={}", topic);
        }
    }
}

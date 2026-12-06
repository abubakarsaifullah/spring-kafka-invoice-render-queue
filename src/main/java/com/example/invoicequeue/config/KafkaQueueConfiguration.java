package com.example.invoicequeue.config;

import com.example.invoicequeue.job.InvoiceRenderJob;
import java.util.HashMap;
import java.util.Map;
import java.util.Set;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.common.config.TopicConfig;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.springframework.boot.kafka.autoconfigure.KafkaConfigBuilder;
import org.springframework.boot.kafka.autoconfigure.KafkaConnectionDetails;
import org.springframework.boot.kafka.autoconfigure.KafkaProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.ShareKafkaListenerContainerFactory;
import org.springframework.kafka.config.TopicBuilder;
import org.springframework.kafka.core.DefaultShareConsumerFactory;
import org.springframework.kafka.core.KafkaAdmin;
import org.springframework.kafka.core.ShareConsumerFactory;
import org.springframework.kafka.listener.ContainerProperties.ShareAckMode;
import org.springframework.kafka.support.serializer.JacksonJsonDeserializer;

@Configuration
public class KafkaQueueConfiguration {

    /**
     * KafkaShareConsumer rejects these consumer-group settings with a ConfigException:
     * for share groups the broker owns offsets, assignment and sessions.
     */
    static final Set<String> UNSUPPORTED_BY_SHARE_CONSUMERS = Set.of(
            ConsumerConfig.AUTO_OFFSET_RESET_CONFIG,
            ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG,
            ConsumerConfig.GROUP_INSTANCE_ID_CONFIG,
            ConsumerConfig.ISOLATION_LEVEL_CONFIG,
            ConsumerConfig.PARTITION_ASSIGNMENT_STRATEGY_CONFIG,
            ConsumerConfig.INTERCEPTOR_CLASSES_CONFIG,
            ConsumerConfig.SESSION_TIMEOUT_MS_CONFIG,
            ConsumerConfig.HEARTBEAT_INTERVAL_MS_CONFIG,
            ConsumerConfig.GROUP_PROTOCOL_CONFIG,
            ConsumerConfig.GROUP_REMOTE_ASSIGNOR_CONFIG);

    @Bean
    NewTopic renderJobsTopic(QueueProperties queue) {
        return TopicBuilder.name(queue.topic())
                .partitions(queue.partitions())
                .replicas(queue.replicas())
                .build();
    }

    @Bean
    NewTopic renderJobsDeadLetterTopic(QueueProperties queue) {
        // KIP-1191: a topic must opt in before a share group may use it as its DLQ.
        return TopicBuilder.name(queue.deadLetterTopic())
                .partitions(1)
                .replicas(queue.replicas())
                .config(TopicConfig.ERRORS_DEADLETTERQUEUE_GROUP_ENABLE_CONFIG, "true")
                .build();
    }

    @Bean
    ShareConsumerFactory<String, InvoiceRenderJob> renderJobConsumerFactory(
            KafkaProperties kafkaProperties, KafkaConnectionDetails connectionDetails, QueueProperties queue) {
        // Build the same client config Boot uses for its own consumers (bootstrap servers,
        // security, spring.kafka.* properties), then remove the consumer-group-only keys.
        Map<String, Object> config = new HashMap<>(KafkaConfigBuilder.of(kafkaProperties)
                .consumer()
                .withConnectionDetails(connectionDetails)
                .build());
        config.keySet().removeAll(UNSUPPORTED_BY_SHARE_CONSUMERS);
        config.put(ConsumerConfig.GROUP_ID_CONFIG, queue.groupId());
        // Rendering is slow: acquire exactly one record per poll so work spreads evenly.
        config.put(ConsumerConfig.MAX_POLL_RECORDS_CONFIG, 1);
        config.put(ConsumerConfig.SHARE_ACQUIRE_MODE_CONFIG, "record_limit");

        return new DefaultShareConsumerFactory<>(
                config,
                StringDeserializer::new,
                () -> new JacksonJsonDeserializer<>(InvoiceRenderJob.class, false));
    }

    @Bean
    ShareKafkaListenerContainerFactory<String, InvoiceRenderJob> renderJobListenerFactory(
            ShareConsumerFactory<String, InvoiceRenderJob> renderJobConsumerFactory,
            QueueProperties queue) {
        var factory = new ShareKafkaListenerContainerFactory<>(renderJobConsumerFactory);
        factory.setConcurrency(queue.concurrency());
        // MANUAL: the listener chooses ACCEPT, RELEASE or REJECT for every record.
        factory.getContainerProperties().setShareAckMode(ShareAckMode.MANUAL);
        factory.getContainerProperties().setShareAcknowledgmentTimeout(queue.lockDuration());
        return factory;
    }

    @Bean(destroyMethod = "close")
    Admin queueAdmin(KafkaAdmin kafkaAdmin) {
        return Admin.create(kafkaAdmin.getConfigurationProperties());
    }
}

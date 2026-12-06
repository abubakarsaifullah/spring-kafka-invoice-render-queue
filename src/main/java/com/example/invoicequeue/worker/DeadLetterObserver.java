package com.example.invoicequeue.worker;

import com.example.invoicequeue.job.JobTracker;
import java.nio.charset.StandardCharsets;
import java.util.UUID;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.header.Header;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

/**
 * Reads the broker-written dead-letter topic with an ordinary consumer group.
 * The broker adds __dlq.errors.* headers that describe the original location.
 */
@Component
public class DeadLetterObserver {

    private static final Logger log = LoggerFactory.getLogger(DeadLetterObserver.class);

    private final JobTracker tracker;

    public DeadLetterObserver(JobTracker tracker) {
        this.tracker = tracker;
    }

    @KafkaListener(
            id = "dead-letter-observer",
            topics = "${app.queue.dead-letter-topic}",
            groupId = "invoice-render-dlq-observer")
    public void observe(ConsumerRecord<String, String> record) {
        String deliveryCount = header(record, "__dlq.errors.delivery.count");
        log.warn("DEAD-LETTER job={} source={}-{}@{} group={} deliveries={} message=\"{}\"",
                record.key(),
                header(record, "__dlq.errors.topic"),
                header(record, "__dlq.errors.partition"),
                header(record, "__dlq.errors.offset"),
                header(record, "__dlq.errors.group"),
                deliveryCount,
                header(record, "__dlq.errors.message"));

        if (record.key() != null) {
            int deliveries = deliveryCount == null ? 0 : Integer.parseInt(deliveryCount);
            tracker.deadLettered(UUID.fromString(record.key()), deliveries,
                    header(record, "__dlq.errors.message"));
        }
    }

    private static String header(ConsumerRecord<?, ?> record, String name) {
        Header header = record.headers().lastHeader(name);
        return header == null ? null : new String(header.value(), StandardCharsets.UTF_8);
    }
}

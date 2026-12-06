package com.example.invoicequeue.config;

import java.util.List;
import java.util.Map;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.AlterConfigOp;
import org.apache.kafka.clients.admin.ConfigEntry;
import org.apache.kafka.common.config.ConfigResource;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.context.SmartLifecycle;
import org.springframework.stereotype.Component;

/**
 * Applies the share-group settings before any listener container starts.
 * They are dynamic group configs stored by the broker, not client properties,
 * so they are written through the Admin API.
 */
@Component
public class ShareGroupInitializer implements SmartLifecycle {

    private static final Logger log = LoggerFactory.getLogger(ShareGroupInitializer.class);

    private final Admin admin;
    private final QueueProperties queue;
    private volatile boolean running;

    public ShareGroupInitializer(Admin admin, QueueProperties queue) {
        this.admin = admin;
        this.queue = queue;
    }

    @Override
    public void start() {
        var group = new ConfigResource(ConfigResource.Type.GROUP, queue.groupId());
        List<AlterConfigOp> settings = List.of(
                set("share.auto.offset.reset", "earliest"),
                set("share.delivery.count.limit", String.valueOf(queue.deliveryAttempts())),
                set("share.record.lock.duration.ms", String.valueOf(queue.lockDuration().toMillis())),
                set("errors.deadletterqueue.topic.name", queue.deadLetterTopic()),
                set("errors.deadletterqueue.copy.record.enable", "true"));
        try {
            admin.incrementalAlterConfigs(Map.of(group, settings)).all().get(30, TimeUnit.SECONDS);
        } catch (InterruptedException ex) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("Interrupted while configuring share group " + queue.groupId(), ex);
        } catch (ExecutionException | TimeoutException ex) {
            throw new IllegalStateException("Could not configure share group " + queue.groupId(), ex);
        }
        log.info("Share group {} configured: delivery limit {}, lock {}, dead-letter topic {}",
                queue.groupId(), queue.deliveryAttempts(), queue.lockDuration(), queue.deadLetterTopic());
        running = true;
    }

    @Override
    public void stop() {
        running = false;
    }

    @Override
    public boolean isRunning() {
        return running;
    }

    @Override
    public int getPhase() {
        // Listener containers start in phase Integer.MAX_VALUE - 100; run just before them.
        return Integer.MAX_VALUE - 200;
    }

    private static AlterConfigOp set(String name, String value) {
        return new AlterConfigOp(new ConfigEntry(name, value), AlterConfigOp.OpType.SET);
    }
}

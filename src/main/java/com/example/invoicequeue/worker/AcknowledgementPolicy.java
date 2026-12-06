package com.example.invoicequeue.worker;

import com.example.invoicequeue.config.QueueProperties;
import org.apache.kafka.clients.consumer.AcknowledgeType;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Component;

/**
 * Maps a processing failure to a share-group acknowledgement.
 * RELEASE makes it available for another attempt; REJECT archives it.
 */
@Component
public class AcknowledgementPolicy {

    private final int maxAttempts;

    @Autowired
    public AcknowledgementPolicy(QueueProperties queue) {
        this(queue.deliveryAttempts());
    }

    AcknowledgementPolicy(int maxAttempts) {
        this.maxAttempts = maxAttempts;
    }

    public AcknowledgeType onFailure(RuntimeException failure, int attempt) {
        boolean transientFailure = failure instanceof RenderEngineUnavailableException;
        if (transientFailure && attempt < maxAttempts) {
            return AcknowledgeType.RELEASE;
        }
        return AcknowledgeType.REJECT;
    }
}

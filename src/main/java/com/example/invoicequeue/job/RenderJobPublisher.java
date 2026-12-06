package com.example.invoicequeue.job;

import com.example.invoicequeue.config.QueueProperties;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;

@Component
public class RenderJobPublisher {

    private final KafkaTemplate<String, InvoiceRenderJob> kafkaTemplate;
    private final QueueProperties queue;
    private final JobTracker tracker;

    public RenderJobPublisher(KafkaTemplate<String, InvoiceRenderJob> kafkaTemplate,
                              QueueProperties queue,
                              JobTracker tracker) {
        this.kafkaTemplate = kafkaTemplate;
        this.queue = queue;
        this.tracker = tracker;
    }

    /**
     * Enqueues a job and waits for the broker acknowledgement. The key is the
     * job ID: with a share group it no longer decides which worker gets the job,
     * but it identifies the job in logs and in dead-letter copies.
     */
    public RecordMetadata enqueue(InvoiceRenderJob job) {
        tracker.queued(job);
        try {
            return kafkaTemplate.send(queue.topic(), job.jobId().toString(), job)
                    .get(10, TimeUnit.SECONDS)
                    .getRecordMetadata();
        } catch (InterruptedException ex) {
            Thread.currentThread().interrupt();
            throw new JobSubmissionException("Interrupted while enqueuing job " + job.jobId(), ex);
        } catch (ExecutionException | TimeoutException ex) {
            throw new JobSubmissionException("Kafka did not acknowledge job " + job.jobId(), ex);
        }
    }
}

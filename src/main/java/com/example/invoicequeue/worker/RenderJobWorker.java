package com.example.invoicequeue.worker;

import com.example.invoicequeue.job.InvoiceRenderJob;
import com.example.invoicequeue.job.JobTracker;
import org.apache.kafka.clients.consumer.AcknowledgeType;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.ShareAcknowledgment;
import org.springframework.stereotype.Component;

@Component
public class RenderJobWorker {

    private static final Logger log = LoggerFactory.getLogger(RenderJobWorker.class);

    private final InvoiceRenderer renderer;
    private final AcknowledgementPolicy policy;
    private final JobTracker tracker;

    public RenderJobWorker(InvoiceRenderer renderer, AcknowledgementPolicy policy, JobTracker tracker) {
        this.renderer = renderer;
        this.policy = policy;
        this.tracker = tracker;
    }

    @KafkaListener(
            id = "invoice-renderer",
            topics = "${app.queue.topic}",
            groupId = "${app.queue.group-id}",
            containerFactory = "renderJobListenerFactory")
    public void render(ConsumerRecord<String, InvoiceRenderJob> record, ShareAcknowledgment acknowledgment) {
        InvoiceRenderJob job = record.value();
        // The broker counts deliveries: 1 on the first acquisition, +1 on every redelivery.
        int attempt = record.deliveryCount().map(Short::intValue).orElse(1);
        String worker = Thread.currentThread().getName();
        tracker.rendering(job, attempt, worker);

        try {
            String location = renderer.render(job, attempt);
            acknowledgment.acknowledge();
            tracker.completed(job, attempt, worker, location);
            log.info("ACCEPT  job={} invoice={} attempt={} partition={} offset={} worker={}",
                    job.jobId(), job.invoiceId(), attempt, record.partition(), record.offset(), worker);
        } catch (RuntimeException failure) {
            if (policy.onFailure(failure, attempt) == AcknowledgeType.RELEASE) {
                acknowledgment.release();
                tracker.released(job, attempt, worker, failure.getMessage());
                log.warn("RELEASE job={} invoice={} attempt={} reason=\"{}\"",
                        job.jobId(), job.invoiceId(), attempt, failure.getMessage());
            } else {
                acknowledgment.reject();
                tracker.rejected(job, attempt, worker, failure.getMessage());
                log.warn("REJECT  job={} invoice={} attempt={} reason=\"{}\"",
                        job.jobId(), job.invoiceId(), attempt, failure.getMessage());
            }
        }
    }
}

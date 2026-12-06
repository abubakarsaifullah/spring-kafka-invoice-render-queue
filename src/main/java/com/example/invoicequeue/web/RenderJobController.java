package com.example.invoicequeue.web;

import com.example.invoicequeue.job.FailureMode;
import com.example.invoicequeue.job.InvoiceRenderJob;
import com.example.invoicequeue.job.JobTracker;
import com.example.invoicequeue.job.JobView;
import com.example.invoicequeue.job.RenderJobPublisher;
import jakarta.validation.Valid;
import jakarta.validation.constraints.Max;
import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.NotBlank;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

@RestController
@RequestMapping("/api/render-jobs")
public class RenderJobController {

    private final RenderJobPublisher publisher;
    private final JobTracker tracker;

    public RenderJobController(RenderJobPublisher publisher, JobTracker tracker) {
        this.publisher = publisher;
        this.tracker = tracker;
    }

    @PostMapping
    public ResponseEntity<SubmittedJob> submit(@Valid @RequestBody SubmitJobRequest request) {
        FailureMode mode = request.failureMode() == null ? FailureMode.NONE : request.failureMode();
        var job = new InvoiceRenderJob(UUID.randomUUID(), request.invoiceId(), request.customerId(), mode, Instant.now());
        return ResponseEntity.accepted().body(SubmittedJob.of(job, publisher.enqueue(job)));
    }

    @PostMapping("/batch")
    public ResponseEntity<List<SubmittedJob>> submitBatch(@Valid @RequestBody BatchRequest request) {
        List<SubmittedJob> submitted = new ArrayList<>();
        for (int i = 1; i <= request.count(); i++) {
            var job = new InvoiceRenderJob(UUID.randomUUID(), "INV-B" + String.format("%03d", i),
                    "customer-" + (i % 3 + 1), FailureMode.NONE, Instant.now());
            submitted.add(SubmittedJob.of(job, publisher.enqueue(job)));
        }
        return ResponseEntity.accepted().body(submitted);
    }

    @GetMapping("/{jobId}")
    public ResponseEntity<JobView> find(@PathVariable UUID jobId) {
        return ResponseEntity.of(tracker.find(jobId));
    }

    public record SubmitJobRequest(
            @NotBlank String invoiceId,
            @NotBlank String customerId,
            FailureMode failureMode) {
    }

    public record BatchRequest(@Min(1) @Max(100) int count) {
    }

    public record SubmittedJob(UUID jobId, String invoiceId, FailureMode failureMode, int partition, long offset) {

        static SubmittedJob of(InvoiceRenderJob job, RecordMetadata metadata) {
            return new SubmittedJob(job.jobId(), job.invoiceId(), job.failureMode(),
                    metadata.partition(), metadata.offset());
        }
    }
}

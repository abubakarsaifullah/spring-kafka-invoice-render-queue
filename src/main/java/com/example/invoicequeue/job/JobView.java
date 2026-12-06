package com.example.invoicequeue.job;

import java.time.Instant;
import java.util.UUID;

public record JobView(
        UUID jobId,
        String invoiceId,
        FailureMode failureMode,
        JobState state,
        int attempts,
        String lastWorker,
        String detail,
        Instant updatedAt
) {

    static JobView queued(InvoiceRenderJob job) {
        return new JobView(job.jobId(), job.invoiceId(), job.failureMode(), JobState.QUEUED,
                0, null, null, Instant.now());
    }

    JobView with(JobState newState, int attempt, String worker, String newDetail) {
        return new JobView(jobId, invoiceId, failureMode, newState,
                Math.max(attempts, attempt),
                worker == null ? lastWorker : worker,
                newDetail,
                Instant.now());
    }
}

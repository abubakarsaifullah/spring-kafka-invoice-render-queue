package com.example.invoicequeue.job;

import java.time.Instant;
import java.util.UUID;

public record InvoiceRenderJob(
        UUID jobId,
        String invoiceId,
        String customerId,
        FailureMode failureMode,
        Instant submittedAt
) {
}

package com.example.invoicequeue.job;

/**
 * Demo switch that makes the renderer fail in a controlled way.
 */
public enum FailureMode {
    /** Renders successfully on the first attempt. */
    NONE,
    /** The PDF engine is busy on the first attempt only; a redelivery succeeds. */
    TRANSIENT,
    /** The PDF engine fails on every attempt; the job exhausts its delivery attempts. */
    ALWAYS_FAIL,
    /** The job data is invalid; retrying can never help. */
    INVALID
}

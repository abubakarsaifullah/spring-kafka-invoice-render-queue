package com.example.invoicequeue.job;

public enum JobState {
    QUEUED,
    RENDERING,
    RELEASED_FOR_RETRY,
    COMPLETED,
    REJECTED,
    DEAD_LETTERED
}

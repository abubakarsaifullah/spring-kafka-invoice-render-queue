package com.example.invoicequeue.job;

public class JobSubmissionException extends RuntimeException {

    public JobSubmissionException(String message, Throwable cause) {
        super(message, cause);
    }
}

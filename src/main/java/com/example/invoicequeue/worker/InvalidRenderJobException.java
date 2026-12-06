package com.example.invoicequeue.worker;

/** A permanent failure: the job itself is wrong, so redelivery cannot help. */
public class InvalidRenderJobException extends RuntimeException {

    public InvalidRenderJobException(String message) {
        super(message);
    }
}

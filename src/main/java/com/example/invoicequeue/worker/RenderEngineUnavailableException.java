package com.example.invoicequeue.worker;

/** A transient failure: another attempt may succeed. */
public class RenderEngineUnavailableException extends RuntimeException {

    public RenderEngineUnavailableException(String message) {
        super(message);
    }
}

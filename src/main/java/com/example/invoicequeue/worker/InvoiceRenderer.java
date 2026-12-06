package com.example.invoicequeue.worker;

import com.example.invoicequeue.config.QueueProperties;
import com.example.invoicequeue.job.InvoiceRenderJob;
import java.time.Duration;
import org.springframework.stereotype.Component;

/**
 * Stands in for a slow PDF engine. The failure modes make redelivery observable.
 */
@Component
public class InvoiceRenderer {

    private final Duration renderTime;

    public InvoiceRenderer(QueueProperties queue) {
        this.renderTime = queue.renderTime();
    }

    public String render(InvoiceRenderJob job, int attempt) {
        switch (job.failureMode()) {
            case INVALID -> throw new InvalidRenderJobException(
                    "Invoice " + job.invoiceId() + " has no line items");
            case ALWAYS_FAIL -> throw new RenderEngineUnavailableException(
                    "PDF engine timed out on attempt " + attempt);
            case TRANSIENT -> {
                if (attempt == 1) {
                    throw new RenderEngineUnavailableException("PDF engine busy on attempt 1");
                }
            }
            case NONE -> {
                // render normally
            }
        }
        try {
            Thread.sleep(renderTime);
        } catch (InterruptedException ex) {
            Thread.currentThread().interrupt();
            throw new RenderEngineUnavailableException("Rendering interrupted");
        }
        return "s3://invoices/" + job.customerId() + "/" + job.invoiceId() + ".pdf";
    }
}

package com.example.invoicequeue;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.boot.context.properties.ConfigurationPropertiesScan;

@SpringBootApplication
@ConfigurationPropertiesScan
public class InvoiceRenderQueueApplication {

    public static void main(String[] args) {
        SpringApplication.run(InvoiceRenderQueueApplication.class, args);
    }
}

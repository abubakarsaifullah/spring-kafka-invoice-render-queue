package com.example.invoicequeue.config;

import jakarta.validation.constraints.Max;
import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;
import java.time.Duration;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.validation.annotation.Validated;

@Validated
@ConfigurationProperties("app.queue")
public record QueueProperties(
        @NotBlank String topic,
        @NotBlank String deadLetterTopic,
        @NotBlank String groupId,
        @Min(1) int partitions,
        @Min(1) int replicas,
        @Min(1) int concurrency,
        // Brokers accept 2..10 unless group.share.min/max.delivery.count.limit are changed.
        @Min(2) @Max(10) int deliveryAttempts,
        @NotNull Duration lockDuration,
        @NotNull Duration renderTime
) {
}

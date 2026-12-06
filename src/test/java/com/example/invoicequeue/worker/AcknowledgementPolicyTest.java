package com.example.invoicequeue.worker;

import static org.assertj.core.api.Assertions.assertThat;

import org.apache.kafka.clients.consumer.AcknowledgeType;
import org.junit.jupiter.api.Test;

class AcknowledgementPolicyTest {

    private final AcknowledgementPolicy policy = new AcknowledgementPolicy(3);

    @Test
    void releasesTransientFailuresWhileAttemptsRemain() {
        var busy = new RenderEngineUnavailableException("busy");

        assertThat(policy.onFailure(busy, 1)).isEqualTo(AcknowledgeType.RELEASE);
        assertThat(policy.onFailure(busy, 2)).isEqualTo(AcknowledgeType.RELEASE);
    }

    @Test
    void rejectsTransientFailureOnTheLastAttempt() {
        var busy = new RenderEngineUnavailableException("busy");

        assertThat(policy.onFailure(busy, 3)).isEqualTo(AcknowledgeType.REJECT);
    }

    @Test
    void rejectsPermanentFailuresImmediately() {
        var invalid = new InvalidRenderJobException("no line items");

        assertThat(policy.onFailure(invalid, 1)).isEqualTo(AcknowledgeType.REJECT);
    }
}

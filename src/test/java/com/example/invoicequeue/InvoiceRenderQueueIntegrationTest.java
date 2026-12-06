package com.example.invoicequeue;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import com.example.invoicequeue.config.QueueProperties;
import com.example.invoicequeue.job.JobState;
import com.example.invoicequeue.job.JobTracker;
import com.example.invoicequeue.job.JobView;
import com.jayway.jsonpath.JsonPath;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.webmvc.test.autoconfigure.AutoConfigureMockMvc;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.kafka.core.DefaultKafkaConsumerFactory;
import org.springframework.kafka.core.DefaultKafkaProducerFactory;
import org.springframework.kafka.test.EmbeddedKafkaBroker;
import org.springframework.kafka.test.context.EmbeddedKafka;
import org.springframework.kafka.test.utils.KafkaTestUtils;
import org.springframework.test.web.servlet.assertj.MockMvcTester;
import org.springframework.test.web.servlet.assertj.MvcTestResult;

@SpringBootTest(properties = "app.queue.render-time=100ms")
@AutoConfigureMockMvc
@EmbeddedKafka(
        brokerProperties = {
                // A single broker cannot host the share-group state topic with three replicas.
                "share.coordinator.state.topic.replication.factor=1",
                "share.coordinator.state.topic.min.isr=1"
        },
        bootstrapServersProperty = "spring.kafka.bootstrap-servers")
class InvoiceRenderQueueIntegrationTest {

    private static final Duration TIMEOUT = Duration.ofSeconds(45);

    @Autowired
    private MockMvcTester mvc;

    @Autowired
    private JobTracker tracker;

    @Autowired
    private Admin admin;

    @Autowired
    private QueueProperties queue;

    @Autowired
    private EmbeddedKafkaBroker broker;

    @BeforeEach
    void allWorkersHaveJoinedTheShareGroup() {
        await().atMost(TIMEOUT).until(() -> shareGroupMembers() == queue.concurrency());
    }

    @Test
    void distributesJobsAcrossWorkersAndAcceptsEveryOne() throws Exception {
        MvcTestResult result = mvc.post().uri("/api/render-jobs/batch")
                .contentType(MediaType.APPLICATION_JSON)
                .content("{\"count\": 12}")
                .exchange();
        assertThat(result).hasStatus(HttpStatus.ACCEPTED);
        List<String> jobIds = JsonPath.read(result.getResponse().getContentAsString(), "$[*].jobId");
        assertThat(jobIds).hasSize(12);

        await().atMost(TIMEOUT).untilAsserted(() -> assertThat(jobIds)
                .allSatisfy(id -> assertThat(job(id).state()).isEqualTo(JobState.COMPLETED)));
        assertThat(jobIds).allSatisfy(id -> assertThat(job(id).attempts()).isEqualTo(1));
        assertThat(tracker.completedByWorker()).as("jobs per worker").hasSizeGreaterThan(1);
    }

    @Test
    void releasesATransientFailureAndAcceptsTheRedelivery() throws Exception {
        String jobId = submit("INV-2001", "TRANSIENT");

        await().atMost(TIMEOUT).until(() -> job(jobId).state() == JobState.COMPLETED);
        assertThat(job(jobId).attempts()).isEqualTo(2);

        assertThat(mvc.get().uri("/api/render-jobs/{id}", jobId))
                .hasStatusOk()
                .bodyJson().extractingPath("$.state").isEqualTo("COMPLETED");
    }

    @Test
    void rejectsAPoisonJobOnItsLastAttemptAndTheBrokerDeadLettersIt() throws Exception {
        String jobId = submit("INV-2002", "ALWAYS_FAIL");

        await().atMost(TIMEOUT).until(() -> job(jobId).state() == JobState.DEAD_LETTERED);
        assertThat(job(jobId).attempts()).isEqualTo(queue.deliveryAttempts());
    }

    @Test
    void rejectsAnInvalidJobWithoutRetrying() throws Exception {
        String jobId = submit("INV-2003", "INVALID");

        await().atMost(TIMEOUT).until(() -> job(jobId).state() == JobState.DEAD_LETTERED);
        assertThat(job(jobId).attempts()).isEqualTo(1);
    }

    @Test
    void rejectsAPayloadThatCannotBeDeserialised() throws Exception {
        String key = UUID.randomUUID().toString();
        try (var producer = new DefaultKafkaProducerFactory<>(
                KafkaTestUtils.producerProps(broker.getBrokersAsString()),
                new StringSerializer(), new StringSerializer()).createProducer()) {
            producer.send(new ProducerRecord<>(queue.topic(), key, "{not json")).get(10, TimeUnit.SECONDS);
        }

        Map<String, Object> props = KafkaTestUtils.consumerProps(broker.getBrokersAsString(), "dlq-assertions", false);
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        try (Consumer<String, String> consumer = new DefaultKafkaConsumerFactory<>(
                props, new StringDeserializer(), new StringDeserializer()).createConsumer()) {
            consumer.subscribe(List.of(queue.deadLetterTopic()));
            await().atMost(TIMEOUT).until(() -> {
                for (ConsumerRecord<String, String> record : consumer.poll(Duration.ofMillis(500))) {
                    if (key.equals(record.key())) {
                        return true;
                    }
                }
                return false;
            });
        }
    }

    @Test
    void rejectsAnIncompleteSubmission() {
        assertThat(mvc.post().uri("/api/render-jobs")
                .contentType(MediaType.APPLICATION_JSON)
                .content("{\"invoiceId\": \"\", \"customerId\": \"customer-1\"}"))
                .hasStatus(HttpStatus.BAD_REQUEST);
    }

    private String submit(String invoiceId, String failureMode) throws Exception {
        MvcTestResult result = mvc.post().uri("/api/render-jobs")
                .contentType(MediaType.APPLICATION_JSON)
                .content("""
                        {"invoiceId": "%s", "customerId": "customer-7", "failureMode": "%s"}
                        """.formatted(invoiceId, failureMode))
                .exchange();
        assertThat(result).hasStatus(HttpStatus.ACCEPTED);
        return JsonPath.read(result.getResponse().getContentAsString(), "$.jobId");
    }

    private JobView job(String jobId) {
        return tracker.find(UUID.fromString(jobId)).orElseThrow();
    }

    private int shareGroupMembers() {
        try {
            return admin.describeShareGroups(List.of(queue.groupId()))
                    .describedGroups().get(queue.groupId())
                    .get(5, TimeUnit.SECONDS)
                    .members().size();
        } catch (Exception ex) {
            return 0; // the group does not exist until the first member joins
        }
    }
}

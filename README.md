# Kafka Share Groups with Spring Boot: A Work Queue on Kafka 4.4

An invoice-rendering work queue that consumes a Kafka topic through a share group: three workers share two partitions, every record is explicitly accepted, released, or rejected, the broker caps delivery attempts, and exhausted jobs land in a Kafka 4.4 dead-letter topic.

Companion article: [Kafka Share Groups with Spring Boot: A Work Queue on Kafka 4.4](https://www.abubakarsaifullah.com/blog/kafka-share-groups-queues-spring-boot)

## Architecture and flow

1. The REST API validates a render request and publishes an InvoiceRenderJob keyed by job ID.
2. ShareGroupInitializer applies the share-group configs (earliest start offset, delivery limit, lock duration, DLQ topic) through the Admin API before the workers start.
3. Three share-consumer workers acquire one job at a time from the same partitions and acknowledge each record with ACCEPT, RELEASE, or REJECT.
4. The broker redelivers released jobs, archives jobs at the delivery limit, and writes rejected or exhausted jobs to dlq.invoice-render-jobs.
5. A classic consumer reads the dead-letter topic, and /api/queue/status reports share-partition lag from the Admin API.

## Prerequisites

- JDK 21
- Maven 3.9 or newer
- Docker with Docker Compose for the local broker (tests do not need Docker)
- A Kafka 4.4 cluster with share.version=2 if you use your own broker

## Technology baseline

| Component | Version or choice |
| --- | --- |
| Java | 21 |
| Spring Boot | 4.2.0 |
| Spring for Apache Kafka | 4.2.0 |
| Kafka clients | 4.4.0 |
| Apache Kafka | 4.4.0 local broker |
| Build | Maven |

## Environment variables

Copy the example file and export the values in your shell. Spring Boot does not automatically load a repository-root `.env` file.

```bash
cp .env.example .env
set -a
. ./.env
set +a
```

| Variable | Local default | Purpose |
| --- | --- | --- |
| `KAFKA_BOOTSTRAP_SERVERS` | `localhost:9092` | Kafka bootstrap address |

Never commit a populated `.env` file or real credentials.

## Build, test, and run

```bash
docker compose up -d
mvn clean verify
mvn spring-boot:run
```

## Usage example

```bash
curl --fail-with-body \
  --request POST \
  --header 'Content-Type: application/json' \
  --data '{"invoiceId":"INV-1003","customerId":"customer-42","failureMode":"ALWAYS_FAIL"}' \
  http://localhost:8080/api/render-jobs

curl --fail-with-body http://localhost:8080/api/queue/status
```

## Testing

Run the complete Maven verification lifecycle:

```bash
mvn clean verify
```

The included tests focus on the deterministic boundaries described in the article. Provider-backed behaviour still requires valid model access and environment-specific integration testing.

## Troubleshooting

- Jobs published before the first start are skipped if share.auto.offset.reset is latest; the app sets it to earliest before the workers join.
- A ConfigException naming auto.offset.reset or enable.auto.commit means consumer-group properties reached the share consumer.
- On a single broker, set share.coordinator.state.topic.replication.factor and share.coordinator.state.topic.min.isr to 1, as compose.yaml does.
- Rejected jobs reach the DLQ only with share.version=2, a dlq.-prefixed topic, and errors.deadletterqueue.group.enable=true on that topic.
- RELEASE, REJECT, and DEAD-LETTER WARN lines are expected only for jobs submitted with a failureMode.

## Security and production notes

- Use TLS/SASL; grant workers Read on the share group and topic, and keep AlterConfigs on the group with the platform pipeline rather than the worker identity.
- Make rendering idempotent by job ID: share groups deliver at least once and expired locks cause duplicates.
- Tune share.record.lock.duration.ms to real processing time or renew locks; alert on AcquisitionLockTimeoutPerSec.
- Monitor share-partition lag, release/reject rates, and DLQ growth; give the DLQ the same retention and ACLs as the source topic.

## Source synchronization

The Java, XML, YAML, SQL, JSON, and text source files in this folder are synchronized from the matching article code fences. The portfolio command `npm run sync:projects` regenerates them, and `npm run validate:projects` checks that article and repository source still match. Files such as this README, `.env.example`, and local Compose helpers are repository support files and are not presented as article snippets.
